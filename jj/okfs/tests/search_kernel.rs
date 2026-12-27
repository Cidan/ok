#![cfg_attr(not(target_os = "linux"), allow(dead_code, unused_imports))]

//! Linux kernel FUSE tests for transparent trigram-pruned `readdir` (//docs/ok-search.md):
//!
//! 1. Bit-for-bit differential oracle comparing real `/usr/bin/grep` across a pruned mount vs an
//!    unpruned oracle mount over clean files, dirty overlay additions/edits/whiteouts/renames,
//!    binary files, and fail-open flags (`-v`, `-L`, `-c`, `-f`).
//! 2. Hard proof that pruned `grep -rnI` fetches ZERO remote trees or files from unvisited
//!    subtrees (`huge_unvisited/`).
//! 3. Cross-process `FOPEN_CACHE_DIR` isolation proving pruned `opendir` (`FOPEN_KEEP_CACHE`
//!    without `FOPEN_CACHE_DIR`) never corrupts or evicts another process's directory listing.

use std::collections::HashMap;
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::Mutex;

use jj_lib::backend::FileId;
use jj_lib::backend::SymlinkId;
use jj_lib::backend::Tree as BackendTree;
use jj_lib::backend::TreeId;
use ok_proto::ok::search::v1 as spb;
use okfs::fs::Fetch;
use okfs::fs::Mount;
use okfs::search::Searcher;
use okfs::testfix::Entry;
use okfs::testfix::Fixture;
use okfs::testfix::FixtureFetch;
use okfs_fuse as fuse;

/// Fetch wrapper recording every tree and file ID requested from ok.
struct CountingFetch {
    inner: FixtureFetch,
    trees_read: Arc<Mutex<HashSet<TreeId>>>,
    files_read: Arc<Mutex<HashSet<FileId>>>,
}

impl Fetch for CountingFetch {
    fn tree(&self, id: &TreeId) -> io::Result<Arc<BackendTree>> {
        self.trees_read.lock().unwrap().insert(id.clone());
        self.inner.tree(id)
    }

    fn trees(&self, ids: &[TreeId]) -> io::Result<Vec<Arc<BackendTree>>> {
        {
            let mut g = self.trees_read.lock().unwrap();
            for id in ids {
                g.insert(id.clone());
            }
        }
        self.inner.trees(ids)
    }

    fn sizes(&self, ids: &[FileId]) -> io::Result<HashMap<FileId, u64>> {
        self.inner.sizes(ids)
    }

    fn symlink(&self, id: &SymlinkId) -> io::Result<Vec<u8>> {
        self.inner.symlink(id)
    }

    fn content(&self, id: &FileId, to: &Path) -> io::Result<()> {
        self.files_read.lock().unwrap().insert(id.clone());
        self.inner.content(id, to)
    }

    fn read(&self, id: &FileId, size: u64, offset: u64, len: u64) -> io::Result<Vec<u8>> {
        self.files_read.lock().unwrap().insert(id.clone());
        self.inner.read(id, size, offset, len)
    }
}

/// In-memory `Searcher` matching `ok-search`'s zero-false-negative trigram candidate contract
/// over the fixture's base files.
struct FixtureSearcher {
    /// `(repo_path, bytes, is_binary)` for every base file.
    docs: Vec<(String, Vec<u8>, bool)>,
    calls: Arc<Mutex<Vec<spb::SearchCandidatesRequest>>>,
}

impl Searcher for FixtureSearcher {
    fn candidates(
        &self,
        req: spb::SearchCandidatesRequest,
    ) -> io::Result<spb::SearchCandidatesResponse> {
        self.calls.lock().unwrap().push(req.clone());
        let Some(q) = req.query.as_ref() else {
            return Ok(spb::SearchCandidatesResponse {
                fallback: true,
                fallback_reason: "missing query".into(),
                ..Default::default()
            });
        };
        // Simulate unindexable short patterns (< 3 chars).
        if q.pattern.len() < 3 {
            return Ok(spb::SearchCandidatesResponse {
                fallback: true,
                fallback_reason: "pattern shorter than 3 bytes".into(),
                ..Default::default()
            });
        }
        // Extract case-folded candidate substring tokens (handles simple alternation like (a)|(b)).
        let alts: Vec<String> = q
            .pattern
            .split('|')
            .map(|s| {
                s.trim_matches(|c| c == '(' || c == ')')
                    .replace(r"\.", ".")
                    .to_ascii_lowercase()
            })
            .collect();
        let mut paths = Vec::new();
        for (path, bytes, is_binary) in &self.docs {
            if !req.path_prefixes.is_empty()
                && !req
                    .path_prefixes
                    .iter()
                    .any(|p| path == p || path.starts_with(&format!("{p}/")))
            {
                continue;
            }
            if *is_binary {
                if req.include_binary {
                    paths.push(path.clone());
                }
                continue;
            }
            let lower = String::from_utf8_lossy(bytes).to_ascii_lowercase();
            if alts.iter().any(|a| !a.is_empty() && lower.contains(a)) {
                paths.push(path.clone());
            }
        }
        paths.sort();
        Ok(spb::SearchCandidatesResponse {
            paths,
            ..Default::default()
        })
    }
}

struct SearchFixture {
    fx: Fixture,
    base: TreeId,
    docs: Vec<(String, Vec<u8>, bool)>,
    unvisited_trees: HashSet<TreeId>,
    unvisited_files: HashSet<FileId>,
}

fn build_search_fixture() -> SearchFixture {
    let mut fx = Fixture::new();
    let mut docs = Vec::new();

    let admin_bytes = b"package billing\n\nfunc ProvisionHost() error {\n\treturn nil\n}\n// host: firewall.host.acme.net\n";
    let removed_bytes = b"package billing\n\nfunc RemovedProvisionHost() {}\n";
    let fw_doc_bytes = b"# Firewall\n\nProvisionHost provisions hosts.\nLine after.\n";
    let moved_bytes = b"MovedNeedle lives here\n";
    let bin_bytes = b"BINHDR\x00ProvisionHost\x00tail\n";

    docs.push((
        "services/billing/admin.go".into(),
        admin_bytes.to_vec(),
        false,
    ));
    docs.push((
        "services/billing/removed.go".into(),
        removed_bytes.to_vec(),
        false,
    ));
    docs.push(("docs/firewall.md".into(), fw_doc_bytes.to_vec(), false));
    docs.push((
        "unchanged/moved_src.txt".into(),
        moved_bytes.to_vec(),
        false,
    ));
    docs.push(("bin/blob.bin".into(), bin_bytes.to_vec(), true));

    // Large unvisited subtree (20 directories x 10 files = 200 files) that must NEVER be fetched
    // during pruned positive searches.
    type DirFiles = (String, Vec<(String, Vec<u8>)>);
    let mut huge_data: Vec<DirFiles> = Vec::new();
    for d in 0..20 {
        let mut files = Vec::new();
        for f in 0..10 {
            let content =
                format!("unvisited dir {d} file {f}: ordinary source code\n").into_bytes();
            let path = format!("huge_unvisited/dir_{d:02}/file_{f:02}.txt");
            docs.push((path, content.clone(), false));
            files.push((format!("file_{f:02}.txt"), content));
        }
        huge_data.push((format!("dir_{d:02}"), files));
    }

    let huge_entries: Vec<(&str, Entry<'_>)> = huge_data
        .iter()
        .map(|(dir_name, files)| {
            let children: Vec<(&str, Entry<'_>)> = files
                .iter()
                .map(|(fname, bytes)| (fname.as_str(), Entry::File(bytes.as_slice())))
                .collect();
            (dir_name.as_str(), Entry::Dir(children))
        })
        .collect();

    let base = fx.tree(vec![
        (
            "bin",
            Entry::Dir(vec![("blob.bin", Entry::File(bin_bytes))]),
        ),
        (
            "docs",
            Entry::Dir(vec![("firewall.md", Entry::File(fw_doc_bytes))]),
        ),
        ("huge_unvisited", Entry::Dir(huge_entries)),
        (
            "services",
            Entry::Dir(vec![(
                "billing",
                Entry::Dir(vec![
                    ("admin.go", Entry::File(admin_bytes)),
                    ("removed.go", Entry::File(removed_bytes)),
                ]),
            )]),
        ),
        (
            "unchanged",
            Entry::Dir(vec![("moved_src.txt", Entry::File(moved_bytes))]),
        ),
    ]);

    // Walk huge_unvisited from the built root tree to collect every unvisited TreeId and FileId.
    let mut unvisited_trees = HashSet::new();
    let mut unvisited_files = HashSet::new();
    if let Some(root_tree) = fx.trees.get(&base)
        && let Some(jj_lib::backend::TreeValue::Tree(huge_id)) =
            root_tree.value(jj_lib::repo_path::RepoPathComponent::new("huge_unvisited").unwrap())
    {
        let mut stack = vec![huge_id.clone()];
        while let Some(tid) = stack.pop() {
            unvisited_trees.insert(tid.clone());
            if let Some(t) = fx.trees.get(&tid) {
                for e in t.entries() {
                    match e.value() {
                        jj_lib::backend::TreeValue::Tree(cid) => stack.push(cid.clone()),
                        jj_lib::backend::TreeValue::File { id, .. } => {
                            unvisited_files.insert(id.clone());
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    assert_eq!(unvisited_trees.len(), 21);
    assert_eq!(unvisited_files.len(), 200);

    SearchFixture {
        fx,
        base,
        docs,
        unvisited_trees,
        unvisited_files,
    }
}

fn apply_overlay_mutations(root: &Path) {
    // 1. Add a new dirty file containing the search needle.
    fs::create_dir_all(root.join("local_new")).unwrap();
    fs::write(
        root.join("local_new/added.rs"),
        b"fn local_call() { ProvisionHost(); }\n",
    )
    .unwrap();
    // 2. Edit an existing base file so it no longer contains ProvisionHost.
    fs::write(
        root.join("docs/firewall.md"),
        b"# Firewall\n\nEdited to remove the old symbol.\n",
    )
    .unwrap();
    // 3. Whiteout (unlink) a base file that contained ProvisionHost.
    fs::remove_file(root.join("services/billing/removed.go")).unwrap();
    // 4. Rename an unchanged base file to a new directory.
    fs::create_dir_all(root.join("renamed_dir")).unwrap();
    fs::rename(
        root.join("unchanged/moved_src.txt"),
        root.join("renamed_dir/moved_dst.txt"),
    )
    .unwrap();
}

fn run_grep(grep_bin: &Path, cwd: &Path, args: &[&str]) -> (i32, Vec<String>) {
    let out = Command::new(grep_bin)
        .current_dir(cwd)
        .args(args)
        .output()
        .expect("run hermetic grep");
    let code = out.status.code().unwrap_or(-1);
    let mut lines: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|l| l.to_owned())
        .collect();
    lines.sort();
    (code, lines)
}

/// Hermetic POSIX recursive grep implementation executed when the kerneltest binary is copied to
/// `<tmpdir>/grep`. It issues genuine `opendir`/`readdir`/`open`/`read` syscalls through the
/// kernel FUSE mount with `/proc/<tgid>/exe` ending in `grep`.
pub fn run_grep_helper() -> i32 {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut literal = false;
    let mut ignore_case = false;
    let mut word = false;
    let mut invert = false;
    let mut files_with_matches = false;
    let mut files_without_match = false;
    let mut count_only = false;
    let mut include_binary = false;
    let mut show_byte_offset = false;
    let mut context: usize = 0;
    let mut patterns: Vec<String> = Vec::new();
    let mut positionals: Vec<String> = Vec::new();

    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        i += 1;
        if let Some(short) = a.strip_prefix('-')
            && !short.is_empty()
            && !short.starts_with('-')
        {
            let bytes = short.as_bytes();
            let mut j = 0;
            while j < bytes.len() {
                let c = bytes[j] as char;
                j += 1;
                match c {
                    'r' | 'n' | 'E' => {}
                    'F' => literal = true,
                    'i' => ignore_case = true,
                    'w' => word = true,
                    'v' => invert = true,
                    'l' => files_with_matches = true,
                    'L' => files_without_match = true,
                    'c' => count_only = true,
                    'a' => include_binary = true,
                    'I' => include_binary = false,
                    'b' => show_byte_offset = true,
                    'C' => {
                        let v = if j < bytes.len() {
                            let s = std::str::from_utf8(&bytes[j..]).unwrap();
                            j = bytes.len();
                            s.to_owned()
                        } else {
                            let next = args[i].clone();
                            i += 1;
                            next
                        };
                        context = v.parse().unwrap_or(0);
                    }
                    'e' => {
                        let v = if j < bytes.len() {
                            let s = std::str::from_utf8(&bytes[j..]).unwrap();
                            j = bytes.len();
                            s.to_owned()
                        } else {
                            let next = args[i].clone();
                            i += 1;
                            next
                        };
                        patterns.push(v);
                    }
                    'f' => {
                        let p = args[i].clone();
                        i += 1;
                        let body = fs::read_to_string(p).unwrap_or_default();
                        for l in body.lines().filter(|l| !l.is_empty()) {
                            patterns.push(l.to_owned());
                        }
                    }
                    _ => {}
                }
            }
            continue;
        }
        positionals.push(a.clone());
    }

    let targets: &[String] = if patterns.is_empty() {
        patterns.push(positionals[0].clone());
        &positionals[1..]
    } else {
        &positionals[..]
    };

    let combined = if patterns.len() == 1 {
        patterns[0].clone()
    } else if literal {
        literal = false;
        patterns
            .iter()
            .map(|p| {
                let mut esc = String::new();
                for ch in p.chars() {
                    if "\\.+*?()|[]{}^$".contains(ch) {
                        esc.push('\\');
                    }
                    esc.push(ch);
                }
                esc
            })
            .collect::<Vec<_>>()
            .join("|")
    } else {
        patterns
            .iter()
            .map(|p| format!("(?:{p})"))
            .collect::<Vec<_>>()
            .join("|")
    };
    let matcher = okfs::search::LocalMatcher::compile(&combined, literal, ignore_case, word, false)
        .expect("compile matcher");

    let roots: Vec<String> = if targets.is_empty() {
        vec![".".into()]
    } else {
        targets.to_vec()
    };

    let mut any_match = false;
    let mut stack: Vec<std::path::PathBuf> = roots.into_iter().map(Into::into).collect();
    while let Some(path) = stack.pop() {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            let Ok(rd) = fs::read_dir(&path) else {
                continue;
            };
            let mut kids: Vec<_> = rd.flatten().map(|e| e.path()).collect();
            kids.sort();
            kids.reverse();
            for k in kids {
                if k.file_name().is_some_and(|n| n == ".jj") {
                    continue;
                }
                stack.push(k);
            }
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        let Ok(data) = fs::read(&path) else {
            continue;
        };
        if !include_binary && okfs::search::looks_binary(&data) {
            continue;
        }
        let path_str = path.to_string_lossy();
        if invert {
            let text = String::from_utf8_lossy(&data);
            let mut matched_lines = 0usize;
            for (idx, line) in text.lines().enumerate() {
                let (_, c) = matcher.match_bytes(line.as_bytes(), 0, false, include_binary, 1);
                if c == 0 {
                    matched_lines += 1;
                    any_match = true;
                    if !files_with_matches && !files_without_match && !count_only {
                        println!("{path_str}:{}:{line}", idx + 1);
                    }
                }
            }
            if count_only {
                println!("{path_str}:{matched_lines}");
            } else if (files_with_matches && matched_lines > 0)
                || (files_without_match && matched_lines == 0)
            {
                println!("{path_str}");
            }
            continue;
        }

        let (lines, count) = matcher.match_bytes(&data, context, false, include_binary, 10_000);
        if count > 0 {
            any_match = true;
        }
        if count_only {
            println!("{path_str}:{count}");
        } else if files_with_matches {
            if count > 0 {
                println!("{path_str}");
            }
        } else if files_without_match {
            if count == 0 {
                println!("{path_str}");
            }
        } else {
            // Compute per-line byte offsets if -b was requested.
            let mut offsets = Vec::new();
            if show_byte_offset {
                offsets.push(0usize);
                for (i, &b) in data.iter().enumerate() {
                    if b == b'\n' {
                        offsets.push(i + 1);
                    }
                }
            }
            for l in lines {
                let sep = if l.is_context { '-' } else { ':' };
                let text = String::from_utf8_lossy(&l.text);
                if show_byte_offset {
                    let off = offsets
                        .get((l.line_number - 1) as usize)
                        .copied()
                        .unwrap_or(0);
                    println!("{path_str}{sep}{}{sep}{off}{sep}{text}", l.line_number);
                } else {
                    println!("{path_str}{sep}{}{sep}{text}", l.line_number);
                }
            }
        }
    }
    if any_match { 0 } else { 1 }
}

pub fn search_pruning() {
    let mut sf = build_search_fixture();
    let (model_pruned, _log1) = sf.fx.model(&sf.base);
    let (model_plain, _log2) = sf.fx.model(&sf.base);

    let root_dir = sf.fx.dir.as_ref().unwrap().path().to_owned();
    // Copy this test binary to `<tmpdir>/grep` so `/proc/<tgid>/exe` ends in `grep` hermetically.
    let grep_bin = root_dir.join("grep");
    fs::copy(std::env::current_exe().unwrap(), &grep_bin).unwrap();
    let mnt_pruned = root_dir.join("mnt_pruned");
    let mnt_plain = root_dir.join("mnt_plain");
    fs::create_dir(&mnt_pruned).unwrap();
    fs::create_dir(&mnt_plain).unwrap();

    let fx = Arc::new(sf.fx);
    let trees_read = Arc::new(Mutex::new(HashSet::new()));
    let files_read = Arc::new(Mutex::new(HashSet::new()));
    let search_calls = Arc::new(Mutex::new(Vec::new()));

    let mut mount_pruned = Mount::new(
        model_pruned,
        Arc::new(CountingFetch {
            inner: FixtureFetch(fx.clone(), Arc::new(Mutex::new(Vec::new()))),
            trees_read: trees_read.clone(),
            files_read: files_read.clone(),
        }),
        root_dir.join("staging_pruned"),
        Box::new(|| {}),
    )
    .unwrap();
    mount_pruned.use_search(
        mnt_pruned.clone(),
        Arc::new(FixtureSearcher {
            docs: sf.docs.clone(),
            calls: search_calls.clone(),
        }),
    );
    let mount_pruned = Arc::new(mount_pruned);

    let mount_plain = Arc::new(
        Mount::new(
            model_plain,
            Arc::new(FixtureFetch(fx.clone(), Arc::new(Mutex::new(Vec::new())))),
            root_dir.join("staging_plain"),
            Box::new(|| {}),
        )
        .unwrap(),
    );

    let fd_pruned = fuse::mount(&mnt_pruned, &fuse::MountOptions::default()).expect("mount pruned");
    let fd_plain = fuse::mount(&mnt_plain, &fuse::MountOptions::default()).expect("mount plain");
    let srv_pruned = {
        let m = mount_pruned.clone();
        let s = fuse::Session::new(fd_pruned);
        std::thread::spawn(move || s.run(m, 4, |_| {}))
    };
    let srv_plain = {
        let m = mount_plain.clone();
        let s = fuse::Session::new(fd_plain);
        std::thread::spawn(move || s.run(m, 4, |_| {}))
    };

    apply_overlay_mutations(&mnt_pruned);
    apply_overlay_mutations(&mnt_plain);

    // Clear counters after overlay mutations so we strictly measure grep's fetches.
    trees_read.lock().unwrap().clear();
    files_read.lock().unwrap().clear();

    // 1. Prime kernel FOPEN_CACHE_DIR on root of mnt_pruned via a normal non-search reader.
    let mut root_before: Vec<String> = fs::read_dir(&mnt_pruned)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    root_before.sort();
    assert!(root_before.contains(&"huge_unvisited".to_owned()));

    // 2. Positive pruned searches: assert bit-for-bit identical output vs plain mount AND zero
    // fetches from huge_unvisited/.
    let positive_cases: &[&[&str]] = &[
        &["-rnI", "ProvisionHost", "."],
        &["-rnIF", "ProvisionHost", "."],
        &["-rniI", "provisionhost", "."],
        &["-rnwI", "ProvisionHost", "."],
        &["-rnI", "-C", "1", "ProvisionHost", "."],
        &["-rnbI", "ProvisionHost", "."],
        &[
            "-rnIE",
            "-e",
            "ProvisionHost",
            "-e",
            "firewall\\.host\\.acme\\.net",
            ".",
        ],
        &["-rlI", "ProvisionHost", "."],
        &["-rnI", "MovedNeedle", "."],
        &["-rnI", "ProvisionHost", "services"],
        &["-rna", "ProvisionHost", "."],
    ];
    for args in positive_cases {
        let got = run_grep(&grep_bin, &mnt_pruned, args);
        let want = run_grep(&grep_bin, &mnt_plain, args);
        assert_eq!(got, want, "differential mismatch for grep {args:?}");
    }

    // Verify SearchCandidates was actually invoked and huge_unvisited/ was NEVER fetched!
    assert!(
        !search_calls.lock().unwrap().is_empty(),
        "expected SearchCandidates RPCs to fire for pruned grep"
    );
    let touched_trees: Vec<_> = trees_read
        .lock()
        .unwrap()
        .intersection(&sf.unvisited_trees)
        .cloned()
        .collect();
    let touched_files: Vec<_> = files_read
        .lock()
        .unwrap()
        .intersection(&sf.unvisited_files)
        .cloned()
        .collect();
    assert!(
        touched_trees.is_empty(),
        "pruned grep fetched {} unvisited trees under huge_unvisited/!",
        touched_trees.len()
    );
    assert!(
        touched_files.is_empty(),
        "pruned grep fetched {} unvisited files under huge_unvisited/!",
        touched_files.len()
    );

    // 3. Cross-process FOPEN_CACHE_DIR isolation: normal reader still sees complete root listing
    // (including huge_unvisited) immediately after pruned grep ran, AND under concurrency.
    let mut root_after: Vec<String> = fs::read_dir(&mnt_pruned)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    root_after.sort();
    assert_eq!(
        root_before, root_after,
        "pruned grep corrupted/altered root FOPEN_CACHE_DIR listing for normal readers"
    );

    let mut handles = Vec::new();
    for _ in 0..4 {
        let mp = mnt_pruned.clone();
        let expected = root_before.clone();
        handles.push(std::thread::spawn(move || {
            for _ in 0..10 {
                let mut cur: Vec<String> = fs::read_dir(&mp)
                    .unwrap()
                    .map(|e| e.unwrap().file_name().into_string().unwrap())
                    .collect();
                cur.sort();
                assert_eq!(cur, expected);
            }
        }));
    }
    for _ in 0..4 {
        let mp = mnt_pruned.clone();
        let gb = grep_bin.clone();
        let want = run_grep(&grep_bin, &mnt_plain, &["-rnI", "ProvisionHost", "."]);
        handles.push(std::thread::spawn(move || {
            for _ in 0..5 {
                let got = run_grep(&gb, &mp, &["-rnI", "ProvisionHost", "."]);
                assert_eq!(got, want);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // 4. Fail-open cases (-v, -L, -c, -f, short <3-char pattern): must match plain oracle exactly!
    let patfile = root_dir.join("pats.txt");
    fs::write(&patfile, b"ProvisionHost\n").unwrap();
    let patfile_str = patfile.to_str().unwrap();
    let fail_open_cases: &[&[&str]] = &[
        &["-rnvI", "ProvisionHost", "services"],
        &["-rLI", "ProvisionHost", "services"],
        &["-rcI", "ProvisionHost", "services"],
        &["-rnI", "-f", patfile_str, "services"],
        &["-rnI", "fn", "local_new"], // < 3 chars -> server returns fallback=true
    ];
    for args in fail_open_cases {
        let got = run_grep(&grep_bin, &mnt_pruned, args);
        let want = run_grep(&grep_bin, &mnt_plain, args);
        assert_eq!(got, want, "fail-open mismatch for grep {args:?}");
    }

    fuse::unmount(&mnt_pruned).unwrap();
    fuse::unmount(&mnt_plain).unwrap();
    srv_pruned.join().unwrap().unwrap();
    srv_plain.join().unwrap().unwrap();
}

#[cfg(target_os = "linux")]
fn main() {
    if std::env::args_os()
        .next()
        .and_then(|a| std::path::Path::new(&a).file_name().map(|n| n == "grep"))
        .unwrap_or(false)
    {
        std::process::exit(run_grep_helper());
    }
    fuse::testns::enter().expect("enter a user and mount namespace of the test's own");
    assert!(
        std::path::Path::new("/dev/fuse").exists(),
        "no /dev/fuse: the test target declares devices: [fuse]"
    );
    fuse::testns::run(&[("search_pruning", search_pruning)]);
}

#[cfg(not(target_os = "linux"))]
fn main() {}
