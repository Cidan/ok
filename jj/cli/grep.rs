//! `jj grep`: indexed code search over virtual workspaces, real checkouts, and arbitrary revisions
//! (docs/okfs.md).

use std::path::Path;
use std::time::Duration;

use jj_cli::cli_util::CommandHelper;
use jj_cli::cli_util::RevisionArg;
use jj_cli::command_error::CommandError;
use jj_cli::command_error::user_error;
use jj_cli::command_error::user_error_with_message;
use jj_cli::ui::Ui;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo as _;
use ok_proto::ok::okfs::v1 as fspb;
use ok_store::OkBackend;
use ok_store::searchpb as spb;
use okfs::search::GlobFilter;
use okfs::search::LocalMatcher;
use okfs::search::MAX_LOCAL_SCAN_BYTES;
use okfs::search::match_prefixes;
use okfs::workingcopy::OkfsWorkingCopy;

/// Search repository files using ok's server-side trigram index merged with local changes
#[derive(clap::Args, Clone, Debug)]
pub struct GrepArgs {
    /// Regular expression (or literal string with `-F`) to search for
    #[arg(value_name = "PATTERN")]
    pattern: String,
    /// Limit search to these paths (default: the entire repository, or current directory if given `.`)
    #[arg(value_hint = clap::ValueHint::AnyPath)]
    paths: Vec<String>,
    /// Interpret PATTERN as a fixed literal string
    #[arg(short = 'F', long)]
    fixed_strings: bool,
    /// Case-insensitive matching
    #[arg(short = 'i', long)]
    ignore_case: bool,
    /// Match whole words only
    #[arg(short = 'w', long)]
    word_regexp: bool,
    /// Match whole lines only
    #[arg(short = 'x', long)]
    line_regexp: bool,
    /// Lines of surrounding context to print around each match
    #[arg(short = 'C', long, default_value_t = 0)]
    context: u32,
    /// Print only matching file paths
    #[arg(short = 'l', long)]
    files_with_matches: bool,
    /// Include only files matching this glob (repeatable)
    #[arg(short = 'g', long = "glob")]
    include_globs: Vec<String>,
    /// Exclude files matching this glob (repeatable)
    #[arg(long = "exclude-glob")]
    exclude_globs: Vec<String>,
    /// Search binary files too
    #[arg(short = 'a', long = "text")]
    include_binary: bool,
    /// Maximum number of matching lines (or files with `-l`) to return
    #[arg(short = 'm', long, default_value_t = 1000)]
    max_matches: u32,
    /// Search a specific revision directly on ok search instead of the working copy
    #[arg(short = 'r', long)]
    revision: Option<RevisionArg>,
    /// Also scan local `.ok/redirections` directories
    #[arg(long)]
    include_redirects: bool,
}

pub async fn run(ui: &mut Ui, command: &CommandHelper, args: GrepArgs) -> Result<(), CommandError> {
    if args.pattern.is_empty() {
        return Err(user_error("search pattern cannot be empty"));
    }
    // Validate regex and globs up front for clear CLI errors.
    let matcher = LocalMatcher::compile(
        &args.pattern,
        args.fixed_strings,
        args.ignore_case,
        args.word_regexp,
        args.line_regexp,
    )
    .map_err(user_error)?;
    let globs =
        GlobFilter::compile(&args.include_globs, &args.exclude_globs).map_err(user_error)?;

    // Fast path 1: searching a specific revision (`-r <rev>`).
    if let Some(rev) = &args.revision {
        let ws = command.workspace_helper_no_snapshot(ui).await?;
        let prefixes = resolve_prefixes(&ws, &args.paths)?;
        let commit = ws.resolve_single_rev(ui, rev).await?;
        let shared = ok_shared(&ws)?;
        let Some(client) = shared.search_client() else {
            return Err(user_error(
                "no ok search endpoint is configured for this repository",
            ));
        };
        let tree_id = commit
            .tree_ids()
            .as_resolved()
            .map(|id| id.to_bytes())
            .ok_or_else(|| {
                user_error("cannot search a conflicted revision directly via ok search")
            })?;
        let req = spb::SearchMatchesRequest {
            repository_id: shared.config.repository_id,
            tree_id,
            commit_id: commit.id().to_bytes(),
            path_prefixes: prefixes,
            query: Some(spb::Query {
                pattern: args.pattern.clone(),
                literal: args.fixed_strings,
                case_insensitive: args.ignore_case,
                word_regexp: args.word_regexp,
                line_regexp: args.line_regexp,
                syntax: spb::QuerySyntax::Re2 as i32,
            }),
            include_globs: args.include_globs.clone(),
            exclude_globs: args.exclude_globs.clone(),
            exclude_paths: Vec::new(),
            exclude_prefixes: Vec::new(),
            sparse_patterns: Vec::new(),
            context_lines: args.context,
            max_matches: args.max_matches,
            include_binary: args.include_binary,
            files_only: args.files_with_matches,
        };
        let frames = ok_store::shared::run(async move {
            match tokio::time::timeout(Duration::from_secs(15), client.matches(req)).await {
                Ok(r) => r,
                Err(_) => Err(tonic::Status::deadline_exceeded(
                    "ok search did not answer in time",
                )),
            }
        })
        .await
        .map_err(|s| user_error(format!("ok search: {}", s.message())))?;
        let mut out = ui.stdout();
        let mut truncated = false;
        for frame in frames {
            match frame.frame {
                Some(spb::search_matches_response::Frame::File(f)) => {
                    write_file_matches(&mut out, &f.path, &f.lines, args.files_with_matches)?;
                }
                Some(spb::search_matches_response::Frame::Summary(sum)) => {
                    if sum.fallback_needed {
                        return Err(user_error(format!(
                            "ok search could not answer this revision: {}",
                            sum.fallback_reason
                        )));
                    }
                    truncated |= sum.truncated;
                }
                None => {}
            }
        }
        if truncated {
            writeln!(
                ui.warning_default(),
                "Search results truncated at {} matches (pass --max-matches to raise)",
                args.max_matches
            )?;
        }
        return Ok(());
    }

    // Fast path 2: virtual workspace -> stream over okfs control socket (merges base + live overlay).
    let ws = command.workspace_helper_no_snapshot(ui).await?;
    let prefixes = resolve_prefixes(&ws, &args.paths)?;
    if let Some(wc) = ws.working_copy().downcast_ref::<OkfsWorkingCopy>() {
        let workspace_id = wc.workspace_id().to_owned();
        let paths = okfs::control::Paths::from_env();
        if let Ok(mut client) = okfs::client::connect(&paths) {
            let req = fspb::Request {
                request: Some(fspb::request::Request::Search(fspb::Search {
                    workspace_id,
                    mount_point: String::new(),
                    path_prefixes: prefixes.clone(),
                    pattern: args.pattern.clone(),
                    literal: args.fixed_strings,
                    case_insensitive: args.ignore_case,
                    word_regexp: args.word_regexp,
                    line_regexp: args.line_regexp,
                    context_lines: args.context,
                    include_globs: args.include_globs.clone(),
                    exclude_globs: args.exclude_globs.clone(),
                    max_matches: args.max_matches,
                    files_only: args.files_with_matches,
                    include_binary: args.include_binary,
                    include_redirects: args.include_redirects,
                })),
            };
            if okfs::control::write_frame(client.stream(), &req).is_ok() {
                let mut out = ui.stdout();
                let mut fallback_needed = false;
                let mut truncated = false;
                let mut emitted_any = false;
                loop {
                    let Some(resp) = client
                        .next_response()
                        .map_err(|e| user_error_with_message("the okfs daemon", e))?
                    else {
                        break;
                    };
                    if !resp.error.is_empty() {
                        return Err(user_error(resp.error));
                    }
                    let Some(fspb::response::Response::Search(ev)) = resp.response else {
                        continue;
                    };
                    if ev.done {
                        fallback_needed = ev.fallback_needed;
                        truncated = ev.truncated;
                        break;
                    }
                    emitted_any = true;
                    write_fs_file_matches(&mut out, &ev.path, &ev.lines, args.files_with_matches)?;
                }
                if !fallback_needed || emitted_any {
                    if truncated {
                        writeln!(
                            ui.warning_default(),
                            "Search results truncated at {} matches (pass --max-matches to raise)",
                            args.max_matches
                        )?;
                    }
                    return Ok(());
                }
            }
        }
    }

    // Fallback (real checkout or ok search offline/unindexed): local bounded regular-file walk.
    let root = ws.workspace_root().to_owned();
    let max = args.max_matches.max(1) as usize;
    let mut out = ui.stdout();
    let truncated = local_walk_search(
        &root,
        &prefixes,
        &matcher,
        &globs,
        args.context as usize,
        args.files_with_matches,
        args.include_binary,
        max,
        &mut out,
    )?;
    if truncated {
        writeln!(
            ui.warning_default(),
            "Search results truncated at {} matches (pass --max-matches to raise)",
            args.max_matches
        )?;
    }
    Ok(())
}

fn ok_shared(
    ws: &jj_cli::cli_util::WorkspaceCommandHelper,
) -> Result<std::sync::Arc<ok_store::Shared>, CommandError> {
    let Some(backend) = ws.repo().store().backend_impl::<OkBackend>() else {
        return Err(user_error("this repository is not backed by ok"));
    };
    Ok(backend.shared().clone())
}

fn resolve_prefixes(
    ws: &jj_cli::cli_util::WorkspaceCommandHelper,
    paths: &[String],
) -> Result<Vec<String>, CommandError> {
    let mut out = Vec::new();
    for p in paths {
        let rp = ws.parse_file_path(p)?;
        let s = rp.as_internal_file_string().trim_matches('/').to_owned();
        if s.is_empty() {
            return Ok(Vec::new());
        }
        out.push(s);
    }
    Ok(out)
}

fn write_file_matches(
    out: &mut impl std::io::Write,
    path: &str,
    lines: &[spb::LineMatch],
    files_only: bool,
) -> Result<(), CommandError> {
    if files_only {
        writeln!(out, "{path}")?;
        return Ok(());
    }
    for l in lines {
        let sep = if l.is_context { '-' } else { ':' };
        write!(out, "{path}{sep}{}{sep}", l.line_number)?;
        out.write_all(&l.text)?;
        out.write_all(b"\n")?;
    }
    Ok(())
}

fn write_fs_file_matches(
    out: &mut impl std::io::Write,
    path: &str,
    lines: &[fspb::SearchLineMatch],
    files_only: bool,
) -> Result<(), CommandError> {
    if files_only {
        writeln!(out, "{path}")?;
        return Ok(());
    }
    for l in lines {
        let sep = if l.is_context { '-' } else { ':' };
        write!(out, "{path}{sep}{}{sep}", l.line_number)?;
        out.write_all(&l.text)?;
        out.write_all(b"\n")?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn local_walk_search(
    root: &Path,
    prefixes: &[String],
    matcher: &LocalMatcher,
    globs: &GlobFilter,
    context_lines: usize,
    files_only: bool,
    include_binary: bool,
    max_matches: usize,
    out: &mut impl std::io::Write,
) -> Result<bool, CommandError> {
    let mut stack: Vec<(String, std::path::PathBuf)> = if prefixes.is_empty() {
        vec![(String::new(), root.to_path_buf())]
    } else {
        prefixes.iter().map(|p| (p.clone(), root.join(p))).collect()
    };
    stack.reverse();

    let mut total = 0usize;
    while let Some((rel, abs)) = stack.pop() {
        if total >= max_matches {
            return Ok(true);
        }
        let Ok(meta) = std::fs::symlink_metadata(&abs) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            let Ok(rd) = std::fs::read_dir(&abs) else {
                continue;
            };
            let mut entries: Vec<(String, std::path::PathBuf)> = Vec::new();
            for entry in rd.flatten() {
                let name = entry.file_name();
                let Some(s) = name.to_str() else {
                    continue;
                };
                if s == ".jj" || s == ".git" {
                    continue;
                }
                let child_rel = if rel.is_empty() {
                    s.to_owned()
                } else {
                    format!("{rel}/{s}")
                };
                entries.push((child_rel, entry.path()));
            }
            entries.sort_by(|a, b| b.0.cmp(&a.0));
            stack.extend(entries);
        } else if meta.is_file() {
            if meta.len() > MAX_LOCAL_SCAN_BYTES
                || !match_prefixes(&rel, prefixes)
                || !globs.matches(&rel)
            {
                continue;
            }
            let Ok(data) = std::fs::read(&abs) else {
                continue;
            };
            let rem = max_matches.saturating_sub(total);
            let (lines, count) =
                matcher.match_bytes(&data, context_lines, files_only, include_binary, rem);
            if count > 0 {
                total += count;
                write_fs_file_matches(out, &rel, &lines, files_only)?;
            }
        }
    }
    Ok(false)
}
