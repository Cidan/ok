#![cfg_attr(not(target_os = "linux"), allow(dead_code))]
//! Workspace search support for okfs (//docs/ok search.md):
//!
//! 1. Local regex/glob/line matching used by the cross-platform control-socket `Search` RPC to
//!    merge server-side `ok search` matches with the live local dirty overlay.
//! 2. Transparent Linux FUSE trigram-pruned `readdir` via `/proc/<tid>` caller inspection,
//!    strict per-binary CLI allowlist parsing, per-`(tgid, starttime)` `SearchSession` caching,
//!    and fail-open fallback for every ambiguous, non-monotonic, or offline case.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::ffi::OsString;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use globset::GlobBuilder;
use globset::GlobSet;
use globset::GlobSetBuilder;
use ok_proto::ok::okfs::v1 as pb;
use ok_proto::ok::search::v1 as spb;
use regex::bytes::Regex;
use regex::bytes::RegexBuilder;

use crate::model::Kind;

/// Maximum local overlay file size scanned by control-socket `Search` (16 MiB, matching ok search).
pub const MAX_LOCAL_SCAN_BYTES: u64 = 16 << 20;

/// Maximum number of concurrent Linux FUSE `SearchSession`s kept per mount.
const MAX_SEARCH_SESSIONS: usize = 64;

/// Maximum number of negatively cached non-search `(tgid, starttime)` entries per mount.
const MAX_NON_SEARCH_CACHE: usize = 256;

/// Idle lifetime of a cached `SearchSession` or negative entry.
const SESSION_TTL: Duration = Duration::from_secs(60);

/// Default candidate limit requested from `ok search` for FUSE `readdir` pruning.
const DEFAULT_MAX_CANDIDATES: u32 = 50_000;

/// Ignore filenames retained in ancestor directories of candidates when the caller honors ignore files.
const IGNORE_FILES: &[&str] = &[".gitignore", ".ignore", ".rgignore"];

// ─── Part 1: Local matcher & filter helpers (Phase 3 control-socket Search) ───

/// Compiled regex matcher for local overlay files.
pub struct LocalMatcher {
    re: Regex,
}

impl LocalMatcher {
    pub fn compile(
        pattern: &str,
        literal: bool,
        case_insensitive: bool,
        word_regexp: bool,
        line_regexp: bool,
    ) -> Result<Self, String> {
        if pattern.is_empty() {
            return Err("search pattern is empty".into());
        }
        let mut expr = if literal {
            regex::escape(pattern)
        } else {
            pattern.to_owned()
        };
        if word_regexp {
            expr = format!(r"\b(?:{expr})\b");
        }
        if line_regexp {
            expr = format!(r"^(?:{expr})$");
        }
        let re = RegexBuilder::new(&expr)
            .case_insensitive(case_insensitive)
            .multi_line(false)
            .unicode(true)
            .build()
            .map_err(|e| format!("invalid search pattern: {e}"))?;
        Ok(Self { re })
    }

    /// Scans `data` line-by-line and returns matching lines with deduplicated context lines.
    /// Returns `(lines, match_count)` where `match_count` counts non-context matching lines.
    pub fn match_bytes(
        &self,
        data: &[u8],
        context_lines: usize,
        files_only: bool,
        include_binary: bool,
        max_remaining: usize,
    ) -> (Vec<pb::SearchLineMatch>, usize) {
        if max_remaining == 0 || (!include_binary && looks_binary(data)) {
            return (Vec::new(), 0);
        }
        let lines: Vec<&[u8]> = split_lines(data);
        if files_only {
            for line in &lines {
                if self.re.is_match(line) {
                    return (Vec::new(), 1);
                }
            }
            return (Vec::new(), 0);
        }

        let mut matched: Vec<(usize, Vec<pb::SearchMatchRange>)> = Vec::new();
        for (idx, line) in lines.iter().enumerate() {
            let mut ranges = Vec::new();
            for m in self.re.find_iter(line) {
                ranges.push(pb::SearchMatchRange {
                    start: m.start() as u32,
                    end: m.end() as u32,
                });
            }
            if !ranges.is_empty() {
                matched.push((idx, ranges));
                if matched.len() >= max_remaining {
                    break;
                }
            }
        }
        if matched.is_empty() {
            return (Vec::new(), 0);
        }

        let match_count = matched.len();
        if context_lines == 0 {
            let out = matched
                .into_iter()
                .map(|(idx, ranges)| pb::SearchLineMatch {
                    line_number: (idx + 1) as u32,
                    text: lines[idx].to_vec(),
                    is_context: false,
                    ranges,
                })
                .collect();
            return (out, match_count);
        }

        let match_map: HashMap<usize, Vec<pb::SearchMatchRange>> = matched.into_iter().collect();
        let mut emit: BTreeMap<usize, bool> = BTreeMap::new();
        for &idx in match_map.keys() {
            let start = idx.saturating_sub(context_lines);
            let end = (idx + context_lines).min(lines.len().saturating_sub(1));
            for i in start..=end {
                let is_match = i == idx || match_map.contains_key(&i);
                emit.entry(i)
                    .and_modify(|m| *m = *m || is_match)
                    .or_insert(is_match);
            }
        }
        let out = emit
            .into_iter()
            .map(|(idx, is_match)| pb::SearchLineMatch {
                line_number: (idx + 1) as u32,
                text: lines[idx].to_vec(),
                is_context: !is_match,
                ranges: if is_match {
                    match_map.get(&idx).cloned().unwrap_or_default()
                } else {
                    Vec::new()
                },
            })
            .collect();
        (out, match_count)
    }
}

pub fn looks_binary(data: &[u8]) -> bool {
    data[..data.len().min(8192)].contains(&0)
}

fn split_lines(data: &[u8]) -> Vec<&[u8]> {
    if data.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut start = 0;
    for (i, &b) in data.iter().enumerate() {
        if b == b'\n' {
            let end = if i > start && data[i - 1] == b'\r' {
                i - 1
            } else {
                i
            };
            out.push(&data[start..end]);
            start = i + 1;
        }
    }
    if start < data.len() {
        let mut end = data.len();
        if end > start && data[end - 1] == b'\r' {
            end -= 1;
        }
        out.push(&data[start..end]);
    }
    out
}

pub fn match_prefixes(path: &str, prefixes: &[String]) -> bool {
    if prefixes.is_empty() {
        return true;
    }
    let p = path.trim_matches('/');
    for pref in prefixes {
        let pref = pref.trim_matches('/');
        if pref.is_empty() || p == pref || p.starts_with(&format!("{pref}/")) {
            return true;
        }
    }
    false
}

pub fn match_sparse(path: &str, sparse: &[String]) -> bool {
    if sparse.is_empty() {
        return true;
    }
    let p = path.trim_matches('/');
    for s in sparse {
        let s = s.trim_matches('/');
        if s.is_empty() || p == s || p.starts_with(&format!("{s}/")) {
            return true;
        }
    }
    false
}

/// Compiled include/exclude glob matcher matching both full repo-relative paths and basenames.
pub struct GlobFilter {
    includes: Option<GlobSet>,
    excludes: Option<GlobSet>,
}

impl GlobFilter {
    pub fn compile(includes: &[String], excludes: &[String]) -> Result<Self, String> {
        let build = |pats: &[String]| -> Result<Option<GlobSet>, String> {
            if pats.is_empty() {
                return Ok(None);
            }
            let mut b = GlobSetBuilder::new();
            for pat in pats {
                let g = GlobBuilder::new(pat)
                    .literal_separator(false)
                    .build()
                    .map_err(|e| format!("invalid glob {pat:?}: {e}"))?;
                b.add(g);
            }
            b.build()
                .map(Some)
                .map_err(|e| format!("invalid glob set: {e}"))
        };
        Ok(Self {
            includes: build(includes)?,
            excludes: build(excludes)?,
        })
    }

    pub fn matches(&self, path: &str) -> bool {
        let base = path.rsplit('/').next().unwrap_or(path);
        if let Some(inc) = &self.includes
            && !inc.is_match(path)
            && !inc.is_match(base)
        {
            return false;
        }
        if let Some(exc) = &self.excludes
            && (exc.is_match(path) || exc.is_match(base))
        {
            return false;
        }
        true
    }
}

// ─── Part 2: Transparent Linux FUSE trigram-pruned readdir (Phase 4) ───

/// Server-side candidate lookup abstraction injected into `Mount` (implemented by `OkSearcher`
/// in production and by fake/recording searchers in kernel FUSE tests).
pub trait Searcher: Send + Sync {
    fn candidates(
        &self,
        req: spb::SearchCandidatesRequest,
    ) -> io::Result<spb::SearchCandidatesResponse>;
}

/// Tree of server-indexed candidate directories and files for one search process group.
#[derive(Debug, Default)]
pub struct CandidateTree {
    /// Repo-relative directory path (`""` for root) -> sorted direct child names and kinds.
    dirs: HashMap<String, BTreeMap<OsString, Kind>>,
    /// Repo-relative prefixes returned as unindexed by the server: never pruned.
    unindexed_prefixes: Vec<String>,
}

impl CandidateTree {
    pub fn from_response(resp: &spb::SearchCandidatesResponse, honors_ignore: bool) -> Self {
        let mut dirs: HashMap<String, BTreeMap<OsString, Kind>> = HashMap::new();
        for raw_path in &resp.paths {
            let clean = raw_path.trim_matches('/');
            if clean.is_empty() {
                continue;
            }
            let parts: Vec<&str> = clean.split('/').collect();
            let mut parent = String::new();
            for (idx, part) in parts.iter().enumerate() {
                let is_file = idx + 1 == parts.len();
                let kind = if is_file { Kind::File } else { Kind::Dir };
                let children = dirs.entry(parent.clone()).or_default();
                children
                    .entry(OsString::from(*part))
                    .and_modify(|k| {
                        // A directory entry takes precedence if both somehow appear.
                        if kind == Kind::Dir {
                            *k = Kind::Dir;
                        }
                    })
                    .or_insert(kind);
                if honors_ignore {
                    for ig in IGNORE_FILES {
                        children.entry(OsString::from(*ig)).or_insert(Kind::File);
                    }
                }
                if !parent.is_empty() {
                    parent.push('/');
                }
                parent.push_str(part);
            }
        }
        if honors_ignore && !dirs.is_empty() {
            let root = dirs.entry(String::new()).or_default();
            for ig in IGNORE_FILES {
                root.entry(OsString::from(*ig)).or_insert(Kind::File);
            }
        }
        let unindexed_prefixes = resp
            .unindexed_prefixes
            .iter()
            .map(|p| p.trim_matches('/').to_owned())
            .filter(|p| !p.is_empty())
            .collect();
        Self {
            dirs,
            unindexed_prefixes,
        }
    }

    /// Whether `dir_path` lies at or beneath an unindexed prefix that must not be pruned.
    pub fn is_unpruned(&self, dir_path: &str) -> bool {
        let d = dir_path.trim_matches('/');
        for pref in &self.unindexed_prefixes {
            if d == pref || d.starts_with(&format!("{pref}/")) {
                return true;
            }
        }
        false
    }

    /// Direct candidate children of `dir_path`, if any.
    pub fn children_of(&self, dir_path: &str) -> Option<&BTreeMap<OsString, Kind>> {
        self.dirs.get(dir_path.trim_matches('/'))
    }
}

/// Active per-`(tgid, starttime)` search state shared across all worker threads of a CLI searcher.
pub struct SearchSession {
    pub tree: Option<CandidateTree>,
    pub honors_ignore: bool,
    pub touches_secret_root: bool,
    last_used: Mutex<Instant>,
}

impl SearchSession {
    fn passthrough() -> Self {
        Self {
            tree: None,
            honors_ignore: false,
            touches_secret_root: false,
            last_used: Mutex::new(Instant::now()),
        }
    }

    fn touch(&self) {
        *self.last_used.lock().unwrap() = Instant::now();
    }

    fn expired(&self) -> bool {
        self.last_used.lock().unwrap().elapsed() > SESSION_TTL
    }
}

/// Slot ensuring concurrent `opendir` calls from worker threads of the same search process issue
/// at most one `SearchCandidates` RPC.
struct SessionSlot {
    ready: OnceLock<Arc<SearchSession>>,
    init_lock: Mutex<()>,
}

impl SessionSlot {
    fn new() -> Self {
        Self {
            ready: OnceLock::new(),
            init_lock: Mutex::new(()),
        }
    }

    fn get_or_init(&self, build: impl FnOnce() -> Arc<SearchSession>) -> Arc<SearchSession> {
        if let Some(s) = self.ready.get() {
            return s.clone();
        }
        let _guard = self.init_lock.lock().unwrap();
        self.ready.get_or_init(build).clone()
    }
}

/// Tracks active CLI search sessions and negatively cached non-search processes for one mount.
pub struct SearchTracker {
    mount_point: PathBuf,
    searcher: Arc<dyn Searcher>,
    state: Mutex<TrackerState>,
}

#[derive(Default)]
struct TrackerState {
    sessions: HashMap<(u32, u64), Arc<SessionSlot>>,
    non_search: HashMap<(u32, u64), Instant>,
}

impl SearchTracker {
    pub fn new(mount_point: PathBuf, searcher: Arc<dyn Searcher>) -> Self {
        // Canonicalize only the parent directory (host FS, never inside the FUSE mount) so parent
        // symlinks match `/proc/<tgid>/cwd` without risking FUSE re-entrancy on adopted mounts.
        let mount_point = match (mount_point.parent(), mount_point.file_name()) {
            (Some(parent), Some(name)) => std::fs::canonicalize(parent)
                .map(|p| p.join(name))
                .unwrap_or(mount_point),
            _ => mount_point,
        };
        Self {
            mount_point,
            searcher,
            state: Mutex::new(TrackerState::default()),
        }
    }

    /// Resolves the active `SearchSession` for Linux kernel TID `pid`, or `None` if the caller is
    /// not a recognized safe positive CLI search (fail open to normal `FOPEN_CACHE_DIR` `opendir`).
    pub fn session_for(
        &self,
        tid: u32,
        base_info: impl FnOnce() -> (Option<Vec<u8>>, Vec<u8>),
    ) -> Option<Arc<SearchSession>> {
        let key = proc_process_key(tid)?;
        let slot = {
            let mut st = self.state.lock().unwrap();
            if let Some(at) = st.non_search.get(&key) {
                if at.elapsed() <= SESSION_TTL {
                    return None;
                }
                st.non_search.remove(&key);
            }
            if let Some(existing) = st.sessions.get(&key) {
                if existing.ready.get().is_some_and(|s| s.expired()) {
                    st.sessions.remove(&key);
                } else {
                    let existing = existing.clone();
                    drop(st);
                    let sess = existing.ready.get().cloned()?;
                    sess.touch();
                    return sess.tree.is_some().then_some(sess);
                }
            }
            // Inspect executable before inserting a session slot so non-searchers never enter
            // `sessions`.
            drop(st);
            let parsed = match inspect_search_caller(key.0, &self.mount_point) {
                CallerDecision::NotSearch => {
                    let mut st = self.state.lock().unwrap();
                    if st.non_search.len() >= MAX_NON_SEARCH_CACHE {
                        st.non_search.retain(|_, at| at.elapsed() <= SESSION_TTL);
                        if st.non_search.len() >= MAX_NON_SEARCH_CACHE {
                            st.non_search.clear();
                        }
                    }
                    st.non_search.insert(key, Instant::now());
                    return None;
                }
                CallerDecision::Passthrough => {
                    let mut st = self.state.lock().unwrap();
                    if st.non_search.len() >= MAX_NON_SEARCH_CACHE {
                        st.non_search.clear();
                    }
                    st.non_search.insert(key, Instant::now());
                    return None;
                }
                CallerDecision::Search(parsed) => parsed,
            };

            let mut st = self.state.lock().unwrap();
            if st.sessions.len() >= MAX_SEARCH_SESSIONS {
                st.sessions
                    .retain(|_, s| s.ready.get().is_none_or(|sess| !sess.expired()));
                if st.sessions.len() >= MAX_SEARCH_SESSIONS
                    && let Some(oldest) = st.sessions.keys().next().copied()
                {
                    st.sessions.remove(&oldest);
                }
            }
            let slot = st
                .sessions
                .entry(key)
                .or_insert_with(|| Arc::new(SessionSlot::new()))
                .clone();
            (slot, parsed)
        };

        let (slot, parsed) = slot;
        let sess = slot.get_or_init(|| self.build_session(parsed, base_info));
        sess.touch();
        sess.tree.is_some().then_some(sess)
    }

    fn build_session(
        &self,
        parsed: ParsedCliSearch,
        base_info: impl FnOnce() -> (Option<Vec<u8>>, Vec<u8>),
    ) -> Arc<SearchSession> {
        let (base_tree, recorded_commit) = base_info();
        let Some(tree_id) = base_tree else {
            return Arc::new(SearchSession::passthrough());
        };
        let touches_secret_root = parsed.path_prefixes.iter().any(|p| {
            let p = p.trim_matches('/');
            p == "secret" || p.starts_with("secret/")
        });
        let req = spb::SearchCandidatesRequest {
            repository_id: 0,
            tree_id,
            commit_id: recorded_commit,
            path_prefixes: parsed.path_prefixes,
            query: Some(parsed.query),
            include_binary: parsed.include_binary,
            max_candidates: DEFAULT_MAX_CANDIDATES,
        };
        let resp = match self.searcher.candidates(req) {
            Ok(r) if !r.fallback => r,
            _ => return Arc::new(SearchSession::passthrough()),
        };
        let tree = CandidateTree::from_response(&resp, parsed.honors_ignore);
        Arc::new(SearchSession {
            tree: Some(tree),
            honors_ignore: parsed.honors_ignore,
            touches_secret_root,
            last_used: Mutex::new(Instant::now()),
        })
    }
}

/// Parsed positive CLI search extracted from `/proc/<tgid>/{exe,cmdline,cwd}`.
#[derive(Clone, Debug, PartialEq)]
pub struct ParsedCliSearch {
    pub query: spb::Query,
    pub path_prefixes: Vec<String>,
    pub include_binary: bool,
    pub honors_ignore: bool,
}

#[derive(Debug, PartialEq)]
enum CallerDecision {
    NotSearch,
    Passthrough,
    Search(ParsedCliSearch),
}

enum ProcNsMode {
    /// `/proc` matches our own PID namespace (standard host Linux): O(1) `/proc/<tid>` lookup.
    Same,
    /// `/proc` is bind-mounted from an outer PID namespace (e.g. nested container/sandbox where
    /// mounting fresh procfs is refused): map inner TID via `NSpid:` column `ns_idx`.
    Outer {
        ns_idx: usize,
        self_pid_ns: Option<PathBuf>,
    },
}

fn proc_ns_mode() -> &'static ProcNsMode {
    static MODE: OnceLock<ProcNsMode> = OnceLock::new();
    MODE.get_or_init(|| {
        let inner_self = std::process::id();
        let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
            return ProcNsMode::Same;
        };
        let outer_self = parse_proc_status_field(&status, "Pid:").unwrap_or(inner_self);
        if outer_self == inner_self {
            return ProcNsMode::Same;
        }
        let nspids = parse_proc_status_nspids(&status);
        let ns_idx = nspids
            .iter()
            .rposition(|&p| p == inner_self)
            .unwrap_or_else(|| nspids.len().saturating_sub(1));
        let self_pid_ns = std::fs::read_link("/proc/self/ns/pid").ok();
        ProcNsMode::Outer {
            ns_idx,
            self_pid_ns,
        }
    })
}

/// Resolves `(proc_tgid, starttime)` for a Linux kernel TID from procfs (zero FUSE syscalls).
/// `proc_tgid` is always in `/proc`'s PID namespace so `/proc/<proc_tgid>/{stat,exe,cmdline,cwd}`
/// works identically on host Linux and inside containers with an outer bind-mounted `/proc`.
fn proc_process_key(tid: u32) -> Option<(u32, u64)> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = tid;
        return None;
    }
    if tid == 0 {
        return None;
    }
    let tgid = match proc_ns_mode() {
        ProcNsMode::Same => {
            let status = std::fs::read_to_string(format!("/proc/{tid}/status")).ok()?;
            parse_proc_status_tgid(&status)?
        }
        ProcNsMode::Outer {
            ns_idx,
            self_pid_ns,
        } => resolve_outer_tgid(tid, *ns_idx, self_pid_ns.as_deref())?,
    };
    let stat = std::fs::read_to_string(format!("/proc/{tgid}/stat")).ok()?;
    let starttime = parse_proc_stat_starttime(&stat)?;
    Some((tgid, starttime))
}

fn resolve_outer_tgid(inner_tid: u32, ns_idx: usize, self_pid_ns: Option<&Path>) -> Option<u32> {
    let entries = std::fs::read_dir("/proc").ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(outer_tgid) = name.to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        if let Some(want_ns) = self_pid_ns
            && std::fs::read_link(format!("/proc/{outer_tgid}/ns/pid"))
                .ok()
                .as_deref()
                != Some(want_ns)
        {
            continue;
        }
        let Ok(status) = std::fs::read_to_string(format!("/proc/{outer_tgid}/status")) else {
            continue;
        };
        if parse_proc_status_nspids(&status).get(ns_idx) == Some(&inner_tid) {
            return Some(outer_tgid);
        }
        if parse_proc_status_field(&status, "Threads:").unwrap_or(1) > 1
            && let Ok(tasks) = std::fs::read_dir(format!("/proc/{outer_tgid}/task"))
        {
            for t in tasks.flatten() {
                let tname = t.file_name();
                let Some(outer_tid) = tname.to_str().and_then(|s| s.parse::<u32>().ok()) else {
                    continue;
                };
                if outer_tid == outer_tgid {
                    continue;
                }
                if let Ok(ts) =
                    std::fs::read_to_string(format!("/proc/{outer_tgid}/task/{outer_tid}/status"))
                    && parse_proc_status_nspids(&ts).get(ns_idx) == Some(&inner_tid)
                {
                    return Some(outer_tgid);
                }
            }
        }
    }
    None
}

fn parse_proc_status_field(status: &str, key: &str) -> Option<u32> {
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix(key) {
            return rest.trim().parse::<u32>().ok();
        }
    }
    None
}

fn parse_proc_status_tgid(status: &str) -> Option<u32> {
    parse_proc_status_field(status, "Tgid:")
}

fn parse_proc_status_nspids(status: &str) -> Vec<u32> {
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("NSpid:") {
            return rest
                .split_whitespace()
                .filter_map(|p| p.parse::<u32>().ok())
                .collect();
        }
    }
    Vec::new()
}

/// Parses field 22 (`starttime`) from Linux `/proc/<pid>/stat`, safely skipping `comm` inside
/// parentheses even when `comm` contains spaces or `')'`.
fn parse_proc_stat_starttime(stat: &str) -> Option<u64> {
    let close = stat.rfind(')')?;
    let after = stat.get(close + 1..)?;
    after.split_whitespace().nth(19)?.parse::<u64>().ok()
}

fn inspect_search_caller(tgid: u32, mount_point: &Path) -> CallerDecision {
    let exe_name = match std::fs::read_link(format!("/proc/{tgid}/exe")) {
        Ok(exe) => {
            let Some(name) = exe.file_name().and_then(|s| s.to_str()) else {
                return CallerDecision::NotSearch;
            };
            name.strip_suffix(" (deleted)").unwrap_or(name).to_owned()
        }
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            match std::fs::read_to_string(format!("/proc/{tgid}/comm")) {
                Ok(comm) => comm.trim().to_owned(),
                Err(_) => return CallerDecision::NotSearch,
            }
        }
        Err(_) => return CallerDecision::NotSearch,
    };
    if !matches!(
        exe_name.as_str(),
        "grep" | "egrep" | "fgrep" | "rg" | "ag" | "ugrep" | "ack"
    ) {
        return CallerDecision::NotSearch;
    }
    let Ok(raw_cmdline) = std::fs::read(format!("/proc/{tgid}/cmdline")) else {
        return CallerDecision::Passthrough;
    };
    let Ok(cwd) = std::fs::read_link(format!("/proc/{tgid}/cwd")) else {
        return CallerDecision::Passthrough;
    };
    let args = split_cmdline(&raw_cmdline);
    match parse_search_cli(&exe_name, &args, &cwd, mount_point) {
        Some(parsed) => CallerDecision::Search(parsed),
        None => CallerDecision::Passthrough,
    }
}

fn split_cmdline(raw: &[u8]) -> Vec<OsString> {
    let trimmed = raw.strip_suffix(&[0]).unwrap_or(raw);
    if trimmed.is_empty() {
        return Vec::new();
    }
    trimmed
        .split(|&b| b == 0)
        .map(|s| OsStr::from_bytes(s).to_owned())
        .collect()
}

/// Pure lexical path normalization (never calls `stat`/`canonicalize`, preventing FUSE re-entrancy).
fn lexical_normalize(base: &Path, arg: &Path) -> PathBuf {
    let joined = if arg.is_absolute() {
        arg.to_path_buf()
    } else {
        base.join(arg)
    };
    let mut out = PathBuf::new();
    for comp in joined.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    out
}

fn resolve_mount_prefixes(
    paths: &[OsString],
    cwd: &Path,
    mount_point: &Path,
) -> Option<Vec<String>> {
    let norm_mount = lexical_normalize(Path::new("/"), mount_point);
    let targets: Vec<OsString> = if paths.is_empty() {
        vec![OsString::from(".")]
    } else {
        paths.to_vec()
    };
    let mut out = Vec::new();
    for raw in targets {
        if raw == "-" {
            return None; // Stdin target: fail open.
        }
        let abs = lexical_normalize(cwd, Path::new(&raw));
        if let Ok(rel) = abs.strip_prefix(&norm_mount) {
            let s = rel.to_str()?.trim_matches('/').to_owned();
            if s.is_empty() {
                // Searching whole mount: no prefix restriction needed.
                return Some(Vec::new());
            }
            if !out.contains(&s) {
                out.push(s);
            }
        } else if norm_mount.starts_with(&abs) {
            // Target is an ancestor of the mount (e.g. searching parent dir containing this mount).
            return Some(Vec::new());
        }
    }
    if out.is_empty() {
        // None of the CLI targets point inside this mount.
        return None;
    }
    Some(out)
}

/// Strictly parses an allowlisted CLI searcher's `argv`. Returns `None` (fail open) on any
/// non-monotonic flag, pattern file, symlink traversal, or unrecognized option.
pub fn parse_search_cli(
    exe_name: &str,
    args: &[OsString],
    cwd: &Path,
    mount_point: &Path,
) -> Option<ParsedCliSearch> {
    if args.is_empty() {
        return None;
    }
    let rest = &args[1..];
    match exe_name {
        "grep" | "egrep" | "fgrep" => parse_grep_cli(exe_name, rest, cwd, mount_point),
        "rg" => parse_rg_cli(rest, cwd, mount_point),
        "ag" | "ugrep" | "ack" => parse_alt_cli(exe_name, rest, cwd, mount_point),
        _ => None,
    }
}

fn combine_patterns(
    patterns: &[String],
    literal: bool,
    syntax: spb::QuerySyntax,
) -> Option<(String, bool, spb::QuerySyntax)> {
    if patterns.is_empty() {
        return None;
    }
    if patterns.len() == 1 {
        return Some((patterns[0].clone(), literal, syntax));
    }
    if literal {
        let joined = patterns
            .iter()
            .map(|p| regex::escape(p))
            .collect::<Vec<_>>()
            .join("|");
        return Some((joined, false, spb::QuerySyntax::Re2));
    }
    match syntax {
        spb::QuerySyntax::Bre => {
            let joined = patterns.join(r"\|");
            Some((joined, false, spb::QuerySyntax::Bre))
        }
        spb::QuerySyntax::Ere | spb::QuerySyntax::Re2 | spb::QuerySyntax::Pcre2 => {
            let joined = patterns
                .iter()
                .map(|p| format!("({p})"))
                .collect::<Vec<_>>()
                .join("|");
            Some((joined, false, syntax))
        }
        spb::QuerySyntax::Unspecified => None,
    }
}

fn parse_grep_cli(
    exe_name: &str,
    args: &[OsString],
    cwd: &Path,
    mount_point: &Path,
) -> Option<ParsedCliSearch> {
    let mut recursive = false;
    let mut literal = exe_name == "fgrep";
    let mut syntax = if exe_name == "egrep" {
        spb::QuerySyntax::Ere
    } else {
        spb::QuerySyntax::Bre
    };
    let mut case_insensitive = false;
    let mut word_regexp = false;
    let mut line_regexp = false;
    let mut include_binary = false;
    let mut patterns: Vec<String> = Vec::new();
    let mut positionals: Vec<OsString> = Vec::new();

    let mut i = 0;
    let mut end_opts = false;
    while i < args.len() {
        let arg = &args[i];
        i += 1;
        if end_opts {
            positionals.push(arg.clone());
            continue;
        }
        let s = arg.to_str()?;
        if s == "--" {
            end_opts = true;
            continue;
        }
        if let Some(long) = s.strip_prefix("--") {
            let (flag, eq_val) = match long.split_once('=') {
                Some((k, v)) => (k, Some(v)),
                None => (long, None),
            };
            match flag {
                "recursive" => recursive = true,
                "dereference-recursive" => return None, // Follows symlinks: fail open.
                "fixed-strings" => literal = true,
                "extended-regexp" => {
                    literal = false;
                    syntax = spb::QuerySyntax::Ere;
                }
                "basic-regexp" => {
                    literal = false;
                    syntax = spb::QuerySyntax::Bre;
                }
                "perl-regexp" => {
                    literal = false;
                    syntax = spb::QuerySyntax::Pcre2;
                }
                "ignore-case" => case_insensitive = true,
                "no-ignore-case" => case_insensitive = false,
                "word-regexp" => word_regexp = true,
                "line-regexp" => line_regexp = true,
                "text" => include_binary = true,
                "binary-files" => {
                    let v = match eq_val {
                        Some(v) => v,
                        None => args.get(i).and_then(|a| a.to_str())?,
                    };
                    if eq_val.is_none() {
                        i += 1;
                    }
                    match v {
                        "text" => include_binary = true,
                        "without-match" | "binary" => include_binary = false,
                        _ => return None,
                    }
                }
                "directories" => {
                    let v = match eq_val {
                        Some(v) => v,
                        None => args.get(i).and_then(|a| a.to_str())?,
                    };
                    if eq_val.is_none() {
                        i += 1;
                    }
                    if v == "recurse" {
                        recursive = true;
                    }
                }
                "regexp" => {
                    let v = match eq_val {
                        Some(v) => v.to_owned(),
                        None => {
                            let next = args.get(i)?.to_str()?.to_owned();
                            i += 1;
                            next
                        }
                    };
                    patterns.push(v);
                }
                // Safe output/display flags without required separate value.
                "line-number" | "with-filename" | "no-filename" | "files-with-matches"
                | "quiet" | "silent" | "no-messages" | "only-matching" | "byte-offset"
                | "initial-tab" | "null" | "color" | "colour" | "line-buffered"
                | "no-group-separator" => {}
                // Safe flags taking one argument.
                "after-context" | "before-context" | "context" | "max-count" | "include"
                | "exclude" | "exclude-dir" | "group-separator" | "devices" => {
                    if eq_val.is_none() {
                        if i >= args.len() {
                            return None;
                        }
                        i += 1;
                    }
                }
                // Mandatory fail-open flags and unrecognized options.
                _ => return None,
            }
            continue;
        }
        if let Some(short) = s.strip_prefix('-')
            && !short.is_empty()
        {
            let bytes = short.as_bytes();
            let mut j = 0;
            while j < bytes.len() {
                let ch = bytes[j] as char;
                j += 1;
                match ch {
                    'r' => recursive = true,
                    'R' => return None, // Follows symlinks: fail open.
                    'F' => literal = true,
                    'E' => {
                        literal = false;
                        syntax = spb::QuerySyntax::Ere;
                    }
                    'G' => {
                        literal = false;
                        syntax = spb::QuerySyntax::Bre;
                    }
                    'P' => {
                        literal = false;
                        syntax = spb::QuerySyntax::Pcre2;
                    }
                    'i' | 'y' => case_insensitive = true,
                    'w' => word_regexp = true,
                    'x' => line_regexp = true,
                    'a' => include_binary = true,
                    'I' => include_binary = false,
                    'n' | 'H' | 'h' | 'l' | 'q' | 's' | 'o' | 'b' | 'T' | 'Z' | 'u' => {}
                    'e' => {
                        let pat = if j < bytes.len() {
                            let rest = std::str::from_utf8(&bytes[j..]).ok()?.to_owned();
                            j = bytes.len();
                            rest
                        } else {
                            let next = args.get(i)?.to_str()?.to_owned();
                            i += 1;
                            next
                        };
                        patterns.push(pat);
                    }
                    'd' => {
                        let val = if j < bytes.len() {
                            let rest = std::str::from_utf8(&bytes[j..]).ok()?;
                            j = bytes.len();
                            rest
                        } else {
                            let next = args.get(i)?.to_str()?;
                            i += 1;
                            next
                        };
                        if val == "recurse" {
                            recursive = true;
                        }
                    }
                    'A' | 'B' | 'C' | 'm' | 'D' => {
                        if j < bytes.len() {
                            j = bytes.len();
                        } else {
                            if i >= args.len() {
                                return None;
                            }
                            i += 1;
                        }
                    }
                    // -v, -L, -c, -f, -z, -U, or unknown -> fail open.
                    _ => return None,
                }
            }
            continue;
        }
        positionals.push(arg.clone());
    }

    if !recursive {
        return None;
    }
    let path_args = if patterns.is_empty() {
        let first = positionals.first()?.to_str()?.to_owned();
        patterns.push(first);
        &positionals[1..]
    } else {
        &positionals[..]
    };

    let (pattern, literal, syntax) = combine_patterns(&patterns, literal, syntax)?;
    if pattern.is_empty() {
        return None;
    }
    let path_prefixes = resolve_mount_prefixes(path_args, cwd, mount_point)?;
    Some(ParsedCliSearch {
        query: spb::Query {
            pattern,
            literal,
            case_insensitive,
            word_regexp,
            line_regexp,
            syntax: syntax as i32,
        },
        path_prefixes,
        include_binary,
        honors_ignore: false,
    })
}

fn parse_rg_cli(args: &[OsString], cwd: &Path, mount_point: &Path) -> Option<ParsedCliSearch> {
    let mut literal = false;
    let mut syntax = spb::QuerySyntax::Re2;
    let mut case_insensitive = false;
    let mut smart_case = false;
    let mut word_regexp = false;
    let mut line_regexp = false;
    let mut include_binary = false;
    let mut honors_ignore = true;
    let mut patterns: Vec<String> = Vec::new();
    let mut positionals: Vec<OsString> = Vec::new();

    let mut i = 0;
    let mut end_opts = false;
    while i < args.len() {
        let arg = &args[i];
        i += 1;
        if end_opts {
            positionals.push(arg.clone());
            continue;
        }
        let s = arg.to_str()?;
        if s == "--" {
            end_opts = true;
            continue;
        }
        if let Some(long) = s.strip_prefix("--") {
            let (flag, eq_val) = match long.split_once('=') {
                Some((k, v)) => (k, Some(v)),
                None => (long, None),
            };
            match flag {
                "fixed-strings" => literal = true,
                "no-fixed-strings" => literal = false,
                "ignore-case" => {
                    case_insensitive = true;
                    smart_case = false;
                }
                "case-sensitive" => {
                    case_insensitive = false;
                    smart_case = false;
                }
                "smart-case" => smart_case = true,
                "word-regexp" => word_regexp = true,
                "line-regexp" => line_regexp = true,
                "text" => include_binary = true,
                "no-text" => include_binary = false,
                "pcre2" | "auto-hybrid-regex" => syntax = spb::QuerySyntax::Pcre2,
                "no-ignore" | "no-ignore-vcs" | "no-ignore-dot" | "unrestricted" => {
                    honors_ignore = false;
                }
                "regexp" => {
                    let v = match eq_val {
                        Some(v) => v.to_owned(),
                        None => {
                            let next = args.get(i)?.to_str()?.to_owned();
                            i += 1;
                            next
                        }
                    };
                    patterns.push(v);
                }
                // Safe boolean/display flags.
                "line-number"
                | "no-line-number"
                | "with-filename"
                | "no-filename"
                | "heading"
                | "no-heading"
                | "files-with-matches"
                | "quiet"
                | "only-matching"
                | "byte-offset"
                | "column"
                | "no-column"
                | "null"
                | "vimgrep"
                | "json"
                | "hidden"
                | "no-ignore-parent"
                | "no-ignore-global"
                | "no-messages"
                | "no-unicode"
                | "crlf"
                | "mmap"
                | "no-mmap"
                | "count"
                | "count-matches"
                | "trim"
                | "no-config"
                | "one-file-system"
                | "pretty"
                | "no-line-buffered"
                | "line-buffered"
                | "block-buffered"
                | "no-context-separator" => {}
                // Safe flags taking one argument.
                "glob"
                | "iglob"
                | "type"
                | "type-not"
                | "after-context"
                | "before-context"
                | "context"
                | "max-count"
                | "max-depth"
                | "threads"
                | "color"
                | "colors"
                | "max-columns"
                | "max-filesize"
                | "engine"
                | "encoding"
                | "context-separator"
                | "field-context-separator"
                | "field-match-separator"
                | "path-separator"
                | "sort"
                | "sortr"
                | "dfa-size-limit"
                | "regex-size-limit" => {
                    if eq_val.is_none() {
                        if i >= args.len() {
                            return None;
                        }
                        i += 1;
                    }
                }
                // Mandatory fail-open (--invert-match, --files-without-match, --files, --stats,
                // --include-zero, --file, --follow, --multiline, --search-zip, --passthru, etc.).
                _ => return None,
            }
            continue;
        }
        if let Some(short) = s.strip_prefix('-')
            && !short.is_empty()
        {
            let bytes = short.as_bytes();
            let mut j = 0;
            while j < bytes.len() {
                let ch = bytes[j] as char;
                j += 1;
                match ch {
                    'F' => literal = true,
                    'i' => {
                        case_insensitive = true;
                        smart_case = false;
                    }
                    's' => {
                        case_insensitive = false;
                        smart_case = false;
                    }
                    'S' => smart_case = true,
                    'w' => word_regexp = true,
                    'x' => line_regexp = true,
                    'a' => include_binary = true,
                    'P' => syntax = spb::QuerySyntax::Pcre2,
                    'u' => honors_ignore = false,
                    'n' | 'N' | 'H' | 'I' | 'l' | 'q' | 'o' | 'b' | '0' | '.' | 'c' | 'p' => {}
                    'e' => {
                        let pat = if j < bytes.len() {
                            let rest = std::str::from_utf8(&bytes[j..]).ok()?.to_owned();
                            j = bytes.len();
                            rest
                        } else {
                            let next = args.get(i)?.to_str()?.to_owned();
                            i += 1;
                            next
                        };
                        patterns.push(pat);
                    }
                    'g' | 't' | 'T' | 'A' | 'B' | 'C' | 'm' | 'd' | 'j' | 'E' | 'M' => {
                        if j < bytes.len() {
                            j = bytes.len();
                        } else {
                            if i >= args.len() {
                                return None;
                            }
                            i += 1;
                        }
                    }
                    // -v, -f, -L, -U, -z, unknown -> fail open.
                    _ => return None,
                }
            }
            continue;
        }
        positionals.push(arg.clone());
    }

    let path_args = if patterns.is_empty() {
        let first = positionals.first()?.to_str()?.to_owned();
        patterns.push(first);
        &positionals[1..]
    } else {
        &positionals[..]
    };

    let (pattern, literal, syntax) = combine_patterns(&patterns, literal, syntax)?;
    if pattern.is_empty() {
        return None;
    }
    if smart_case {
        case_insensitive = !pattern.chars().any(|c| c.is_uppercase());
    }
    let path_prefixes = resolve_mount_prefixes(path_args, cwd, mount_point)?;
    Some(ParsedCliSearch {
        query: spb::Query {
            pattern,
            literal,
            case_insensitive,
            word_regexp,
            line_regexp,
            syntax: syntax as i32,
        },
        path_prefixes,
        include_binary,
        honors_ignore,
    })
}

fn parse_alt_cli(
    exe_name: &str,
    args: &[OsString],
    cwd: &Path,
    mount_point: &Path,
) -> Option<ParsedCliSearch> {
    let mut literal = false;
    let mut case_insensitive = false;
    let mut word_regexp = false;
    let mut include_binary = false;
    let mut honors_ignore = exe_name == "ag";
    let mut patterns: Vec<String> = Vec::new();
    let mut positionals: Vec<OsString> = Vec::new();

    let mut i = 0;
    let mut end_opts = false;
    while i < args.len() {
        let arg = &args[i];
        i += 1;
        if end_opts {
            positionals.push(arg.clone());
            continue;
        }
        let s = arg.to_str()?;
        if s == "--" {
            end_opts = true;
            continue;
        }
        if s.starts_with("--") {
            match s {
                "--fixed-strings" | "--literal" => literal = true,
                "--ignore-case" => case_insensitive = true,
                "--word-regexp" => word_regexp = true,
                "--no-ignore" | "--unrestricted" => honors_ignore = false,
                "--nocolor" | "--color" | "--nogroup" | "--line-number" => {}
                _ => return None,
            }
            continue;
        }
        if let Some(short) = s.strip_prefix('-')
            && !short.is_empty()
        {
            let bytes = short.as_bytes();
            let mut j = 0;
            while j < bytes.len() {
                let ch = bytes[j] as char;
                j += 1;
                match ch {
                    'F' | 'Q' => literal = true,
                    'i' => case_insensitive = true,
                    'w' => word_regexp = true,
                    'a' => include_binary = true,
                    'r' | 'n' | 'H' | 'h' | 'l' | 'q' | 'o' | 's' => {}
                    'u' => honors_ignore = false,
                    'e' => {
                        let pat = if j < bytes.len() {
                            let rest = std::str::from_utf8(&bytes[j..]).ok()?.to_owned();
                            j = bytes.len();
                            rest
                        } else {
                            let next = args.get(i)?.to_str()?.to_owned();
                            i += 1;
                            next
                        };
                        patterns.push(pat);
                    }
                    'A' | 'B' | 'C' | 'm' => {
                        if j < bytes.len() {
                            j = bytes.len();
                        } else {
                            if i >= args.len() {
                                return None;
                            }
                            i += 1;
                        }
                    }
                    _ => return None,
                }
            }
            continue;
        }
        positionals.push(arg.clone());
    }

    let path_args = if patterns.is_empty() {
        let first = positionals.first()?.to_str()?.to_owned();
        patterns.push(first);
        &positionals[1..]
    } else {
        &positionals[..]
    };

    let (pattern, literal, syntax) = combine_patterns(&patterns, literal, spb::QuerySyntax::Pcre2)?;
    if pattern.is_empty() {
        return None;
    }
    let path_prefixes = resolve_mount_prefixes(path_args, cwd, mount_point)?;
    Some(ParsedCliSearch {
        query: spb::Query {
            pattern,
            literal,
            case_insensitive,
            word_regexp,
            line_regexp: false,
            syntax: syntax as i32,
        },
        path_prefixes,
        include_binary,
        honors_ignore,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(xs: &[&str]) -> Vec<OsString> {
        xs.iter().map(OsString::from).collect()
    }

    #[test]
    fn parses_proc_stat_with_parens_in_comm() {
        let stat = "1234 (my (weird) grep) S 1 1234 1234 0 -1 4194304 1 0 0 0 0 0 0 0 20 0 1 0 987654321 1000 100";
        assert_eq!(parse_proc_stat_starttime(stat), Some(987654321));
        assert_eq!(
            parse_proc_status_tgid("Name:\tgrep\nTgid:\t4242\n"),
            Some(4242)
        );
        assert_eq!(
            parse_proc_status_nspids("Pid:\t48231\nNSpid:\t48231\t12\n"),
            vec![48231, 12]
        );
    }

    #[test]
    fn parses_grep_positive_and_fail_open_flags() {
        let mnt = Path::new("/work/acme");
        let cwd = Path::new("/work/acme");

        // Positive recursive grep.
        let p = parse_search_cli(
            "grep",
            &os(&["grep", "-rn", "ProvisionHost", "."]),
            cwd,
            mnt,
        )
        .unwrap();
        assert_eq!(p.query.pattern, "ProvisionHost");
        assert!(!p.query.literal);
        assert_eq!(p.query.syntax, spb::QuerySyntax::Bre as i32);
        assert!(p.path_prefixes.is_empty());

        // Subdir relative to cwd.
        let p = parse_search_cli(
            "grep",
            &os(&["grep", "-rniF", "-C", "2", "ProvisionHost", "tools/acme"]),
            cwd,
            mnt,
        )
        .unwrap();
        assert!(p.query.literal);
        assert!(p.query.case_insensitive);
        assert_eq!(p.path_prefixes, vec!["tools/acme"]);

        // Multiple -e patterns.
        let p = parse_search_cli(
            "grep",
            &os(&["grep", "-rE", "-e", "foo", "-e", "bar", "."]),
            cwd,
            mnt,
        )
        .unwrap();
        assert_eq!(p.query.pattern, "(foo)|(bar)");

        // Mandatory fail-open cases.
        assert!(parse_search_cli("grep", &os(&["grep", "-n", "foo", "a.go"]), cwd, mnt).is_none());
        assert!(parse_search_cli("grep", &os(&["grep", "-rnv", "foo", "."]), cwd, mnt).is_none());
        assert!(parse_search_cli("grep", &os(&["grep", "-rL", "foo", "."]), cwd, mnt).is_none());
        assert!(parse_search_cli("grep", &os(&["grep", "-rc", "foo", "."]), cwd, mnt).is_none());
        assert!(
            parse_search_cli("grep", &os(&["grep", "-rf", "pats.txt", "."]), cwd, mnt).is_none()
        );
        assert!(parse_search_cli("grep", &os(&["grep", "-Rn", "foo", "."]), cwd, mnt).is_none());
        assert!(parse_search_cli("grep", &os(&["grep", "-rz", "foo", "."]), cwd, mnt).is_none());
        assert!(
            parse_search_cli(
                "grep",
                &os(&["grep", "-r", "--unknown", "foo", "."]),
                cwd,
                mnt
            )
            .is_none()
        );
    }

    #[test]
    fn parses_rg_positive_and_fail_open_flags() {
        let mnt = Path::new("/work/acme");
        let cwd = Path::new("/work/acme/tools");

        let p = parse_search_cli(
            "rg",
            &os(&["rg", "-n", "--no-heading", "-S", "provisionhost"]),
            cwd,
            mnt,
        )
        .unwrap();
        assert!(p.query.case_insensitive);
        assert!(p.honors_ignore);
        assert_eq!(p.path_prefixes, vec!["tools"]);

        // Fail-open cases.
        assert!(parse_search_cli("rg", &os(&["rg", "-v", "foo"]), cwd, mnt).is_none());
        assert!(parse_search_cli("rg", &os(&["rg", "--files"]), cwd, mnt).is_none());
        assert!(parse_search_cli("rg", &os(&["rg", "--stats", "foo"]), cwd, mnt).is_none());
        assert!(parse_search_cli("rg", &os(&["rg", "-L", "foo"]), cwd, mnt).is_none());
        assert!(parse_search_cli("rg", &os(&["rg", "-U", "foo"]), cwd, mnt).is_none());
        assert!(parse_search_cli("rg", &os(&["rg", "-f", "p.txt"]), cwd, mnt).is_none());
        assert!(
            parse_search_cli("rg", &os(&["rg", "--include-zero", "-c", "foo"]), cwd, mnt).is_none()
        );
    }

    #[test]
    fn candidate_tree_builds_ancestors_and_ignore_files() {
        let resp = spb::SearchCandidatesResponse {
            paths: vec![
                "services/billing/admin.go".into(),
                "docs/firewall.md".into(),
            ],
            unindexed_prefixes: vec!["experimental/big".into()],
            ..Default::default()
        };
        let tree = CandidateTree::from_response(&resp, true);
        let root = tree.children_of("").unwrap();
        assert_eq!(root.get(OsStr::new("services")), Some(&Kind::Dir));
        assert_eq!(root.get(OsStr::new("docs")), Some(&Kind::Dir));
        assert_eq!(root.get(OsStr::new(".ignore")), Some(&Kind::File));
        assert!(!root.contains_key(OsStr::new("bootstrap")));
        assert!(tree.is_unpruned("experimental/big"));
        assert!(tree.is_unpruned("experimental/big/sub"));
        assert!(!tree.is_unpruned("services"));
    }

    #[test]
    fn local_matcher_deduplicates_context_and_skips_binary() {
        let m = LocalMatcher::compile("needle", true, false, false, false).unwrap();
        let data = b"l1\nneedle 1\nl3\nneedle 2\nl5\nl6\n";
        let (lines, count) = m.match_bytes(data, 1, false, false, 100);
        assert_eq!(count, 2);
        let nums: Vec<(u32, bool)> = lines
            .iter()
            .map(|l| (l.line_number, l.is_context))
            .collect();
        assert_eq!(
            nums,
            vec![(1, true), (2, false), (3, true), (4, false), (5, true)]
        );

        let bin = b"prefix\x00needle\n";
        assert_eq!(m.match_bytes(bin, 0, false, false, 100).1, 0);
        assert_eq!(m.match_bytes(bin, 0, false, true, 100).1, 1);
    }
}
