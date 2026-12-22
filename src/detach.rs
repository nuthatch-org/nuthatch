//! `nuthatch dev --detach` and `nuthatch stop` (#2987): run `dev` in the background, return once it
//! serves, and stop it again. The log and the record of the process live outside the nest, because
//! every file inside one counts toward its NID.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::cli_error::{tag, tag_with_next, Code};

/// How long a detached `dev` has to answer `/ready` with a first poll behind it.
const READY_WITHIN: Duration = Duration::from_secs(120);
/// How long `stop` waits for the process to finish its shutdown.
const STOP_WITHIN: Duration = Duration::from_secs(30);
const RECORD: &str = "dev.json";
const LOG: &str = "dev.log";

#[derive(Serialize, Deserialize)]
struct Record {
    pid: u32,
    dir: PathBuf,
    url: String,
    log: PathBuf,
    /// The executable spawned, which is what identifies the process later, whatever it is named.
    exe: PathBuf,
    /// When it started, so a later process given the same pid is not taken for it.
    started: u64,
}

/// `$XDG_STATE_HOME/nuthatch/dev/<hash of the nest's path>/`, else under `~/.local/state`.
pub fn state_dir_from(
    xdg_state: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
    nest: &Path,
) -> Option<PathBuf> {
    use sha2::Digest as _;
    let base = xdg_state
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| {
            home.map(PathBuf::from)
                .filter(|p| p.is_absolute())
                .map(|h| h.join(".local").join("state"))
        })?;
    let key = hex::encode(&sha2::Sha256::digest(nest.as_os_str().as_encoded_bytes())[..8]);
    Some(base.join("nuthatch").join("dev").join(key))
}

pub(crate) fn state_dir(nest: &Path) -> Result<PathBuf> {
    state_dir_from(
        std::env::var_os("XDG_STATE_HOME"),
        std::env::var_os("HOME"),
        nest,
    )
    .context("--detach keeps its log in $XDG_STATE_HOME or $HOME, and neither is set")
}

/// Creates `dir` (and parents) if missing, owner-only, and refuses one another user owns; one this
/// user owns but left open is closed to `0700`. What lives in it (a log that can hold an admin
/// token, a pid to signal) is never readable or plantable by another account.
pub(crate) fn ensure_private_dir(dir: &Path) -> Result<()> {
    use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .with_context(|| format!("creating {}", dir.display()))?;
    let meta = std::fs::symlink_metadata(dir)?;
    // SAFETY: geteuid has no preconditions.
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } {
        bail!("{} is not a directory owned by this user", dir.display());
    }
    if meta.mode() & 0o077 != 0 {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting {}", dir.display()))?;
    }
    Ok(())
}

/// A new file for `path`, mode `0600`, replacing whatever was there rather than writing through it.
pub(crate) fn create_private_file(path: &Path) -> Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("replacing {}", path.display())),
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("creating {}", path.display()))
}

fn nest_path(dir: &str) -> Result<PathBuf> {
    let path = std::fs::canonicalize(dir).with_context(|| format!("no directory at {dir}"));
    let path = path.map_err(|e| tag(Code::NoNest, e))?;
    let is_nest = [
        crate::config::CONFIG_FILE,
        crate::runtime::MOUNTS_FILE,
        crate::runtime::LEGACY_ROOST_FILE,
    ]
    .iter()
    .any(|f| path.join(f).exists());
    if !is_nest {
        return Err(tag(
            Code::NoNest,
            anyhow::anyhow!(
                "no {} or {} in {} - run `nuthatch init 0xADDRESS` here first, or pass --dir with the \
                 nest's directory",
                crate::config::CONFIG_FILE,
                crate::runtime::MOUNTS_FILE,
                path.display()
            ),
        ));
    }
    Ok(path)
}

/// Where to ask a server bound to `listen`: a wildcard bind answers on loopback.
fn local_url(listen: &str) -> String {
    let (host, port) = listen.rsplit_once(':').unwrap_or((listen, "8288"));
    let host = match host {
        "0.0.0.0" | "" => "127.0.0.1",
        "[::]" => "[::1]",
        h => h,
    };
    format!("http://{host}:{port}")
}

fn read_record(state: &Path) -> Option<Record> {
    let raw = std::fs::read_to_string(state.join(RECORD)).ok()?;
    serde_json::from_str(&raw).ok()
}

/// Every detached dev recorded under `root` whose process is still ours. A record that cannot be
/// read or confirmed is skipped: this only feeds hints, it never signals anything.
fn running_under(root: &Path) -> Vec<Record> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut found: Vec<Record> = entries
        .flatten()
        .filter_map(|e| read_record(&e.path()))
        .filter(|r| identify(r.pid, &r.exe, r.started) == Identity::Ours)
        .collect();
    found.sort_by(|a, b| a.dir.cmp(&b.dir));
    found
}

fn running_devs() -> Vec<Record> {
    match state_dir(Path::new("/")) {
        Ok(one) => one.parent().map(running_under).unwrap_or_default(),
        Err(_) => Vec::new(),
    }
}

/// The `host:port` tail of a record's url, to compare with a `--listen` value.
fn port_of(listen: &str) -> &str {
    listen.rsplit_once(':').map_or("8288", |(_, p)| p)
}

fn port_in_use_message(listen: &str, holders: &[&Record], program: &str) -> String {
    if holders.is_empty() {
        return format!(
            "{listen} is already in use: another process listens there (not a nuthatch dev started \
             with --detach; find it with `lsof -i :{}`)",
            port_of(listen)
        );
    }
    let mut msg = format!("{listen} is already in use by a detached nuthatch dev:");
    for r in holders {
        msg.push_str(&format!(
            "\n  pid {} for {}; stop it with `{}`",
            r.pid,
            r.dir.display(),
            stop_hint(program, &r.dir)
        ));
    }
    msg.push_str("\nor pass --listen 127.0.0.1:<free port>");
    msg
}

/// The `port_in_use` failure for `listen`, naming any detached `dev` of this user that holds it.
/// `lead` goes first in the message.
pub(crate) fn port_in_use(listen: &str, lead: &str) -> anyhow::Error {
    let url = local_url(listen);
    let running = running_devs();
    // A detached child that lost the bind race finds its own record here.
    let holders: Vec<&Record> = running
        .iter()
        .filter(|r| r.url == url && r.pid != std::process::id())
        .collect();
    let program = crate::launcher::program();
    let mut next = "pass --listen 127.0.0.1:<free port>".to_string();
    for r in &holders {
        next.push_str(&format!(", or run `{}`", stop_hint(program, &r.dir)));
    }
    let message = port_in_use_message(listen, &holders, program);
    tag_with_next(Code::PortInUse, next, anyhow::anyhow!("{lead}{message}"))
}

fn not_running_hint(nest: &Path, others: &[Record], program: &str) -> String {
    let mut msg = format!(
        "no nuthatch dev started with --detach is running for {}",
        nest.display()
    );
    if !others.is_empty() {
        msg.push_str("\nbut these are running (pid, address, nest):");
        for r in others {
            msg.push_str(&format!(
                "\n  pid {}  {}  {}; stop it with `{}`",
                r.pid,
                r.url,
                r.dir.display(),
                stop_hint(program, &r.dir)
            ));
        }
    }
    msg
}

/// What the pid in a record is now. A recycled pid running something else is not ours to stop.
#[derive(Debug, PartialEq)]
pub(crate) enum Identity {
    /// No such process, a zombie, another user's, or a later process given the same pid.
    Gone,
    /// The process started then, running the executable the record names.
    Ours,
    Other(PathBuf),
    /// The process started then, and what it runs could not be read: never signalled on a guess.
    Unconfirmed(String),
}

pub(crate) fn identify(pid: u32, exe: &Path, started: u64) -> Identity {
    let Ok(pid_t) = libc::pid_t::try_from(pid) else {
        return Identity::Gone;
    };
    // SAFETY: signal 0 checks for the process without sending anything.
    if unsafe { libc::kill(pid_t, 0) } != 0 {
        // EPERM is a process of another user, which this user did not start.
        return Identity::Gone;
    }
    match process_start(pid_t) {
        Ok(Some(t)) if t == started => {}
        Ok(_) => return Identity::Gone,
        Err(why) => return Identity::Unconfirmed(why),
    }
    match executable_of(pid_t) {
        Ok(path) if same_executable(&path, exe) => Identity::Ours,
        Ok(path) => Identity::Other(path),
        Err(why) => Identity::Unconfirmed(why),
    }
}

/// When the process started, in the kernel's own units, or `None` for a zombie: it has exited, and
/// waits only for a parent that may never reap it.
#[cfg(target_os = "linux")]
pub(crate) fn process_start(pid: libc::pid_t) -> std::result::Result<Option<u64>, String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .map_err(|e| format!("/proc/{pid}/stat could not be read: {e}"))?;
    // The command name may hold spaces and parentheses; the fields after its last `)` do not.
    let rest = stat
        .rsplit_once(')')
        .map(|(_, r)| r)
        .ok_or_else(|| format!("/proc/{pid}/stat has no command name"))?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    // Field 3 is the state, field 22 the start time in clock ticks since boot.
    if fields.first() == Some(&"Z") {
        return Ok(None);
    }
    fields
        .get(19)
        .and_then(|t| t.parse().ok())
        .map(Some)
        .ok_or_else(|| format!("/proc/{pid}/stat has no start time"))
}

#[cfg(target_os = "macos")]
pub(crate) fn process_start(pid: libc::pid_t) -> std::result::Result<Option<u64>, String> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: the buffer is a proc_bsdinfo, and its size is the size passed.
    let n = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if n != size {
        let err = std::io::Error::last_os_error();
        // A zombie answers kill(pid, 0), and proc_pidinfo no longer finds it.
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(None);
        }
        return Err(format!("proc_pidinfo failed: {err}"));
    }
    // SAFETY: proc_pidinfo filled all of it.
    let info = unsafe { info.assume_init() };
    if info.pbi_status == libc::SZOMB {
        return Ok(None);
    }
    Ok(Some(
        info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec,
    ))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn process_start(_: libc::pid_t) -> std::result::Result<Option<u64>, String> {
    Err("this platform gives no way to read when a process started".into())
}

fn same_executable(running: &Path, recorded: &Path) -> bool {
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    running == recorded || canon(running) == canon(recorded)
}

#[cfg(target_os = "linux")]
fn executable_of(pid: libc::pid_t) -> std::result::Result<PathBuf, String> {
    let link = std::fs::read_link(format!("/proc/{pid}/exe"))
        .map_err(|e| format!("/proc/{pid}/exe could not be read: {e}"))?;
    // A binary replaced on disk since it started still names its old path.
    let shown = link.to_string_lossy();
    Ok(PathBuf::from(
        shown.strip_suffix(" (deleted)").unwrap_or(&shown),
    ))
}

#[cfg(target_os = "macos")]
fn executable_of(pid: libc::pid_t) -> std::result::Result<PathBuf, String> {
    use std::os::unix::ffi::OsStrExt as _;
    let mut buf = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: the buffer is as long as the size passed.
    let n = unsafe { libc::proc_pidpath(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
    if n <= 0 {
        return Err(format!(
            "proc_pidpath failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    buf.truncate(n as usize);
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(&buf)))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn executable_of(_: libc::pid_t) -> std::result::Result<PathBuf, String> {
    Err("this platform gives no way to read a process's executable".into())
}

/// The record's process, if it is still ours. One that cannot be identified stops the command:
/// neither a second start nor a signal is safe on a guess.
fn still_ours(record: &Record, record_path: &Path) -> Result<bool> {
    verdict(
        identify(record.pid, &record.exe, record.started),
        record,
        record_path,
    )
}

fn verdict(identity: Identity, record: &Record, record_path: &Path) -> Result<bool> {
    match identity {
        Identity::Ours => Ok(true),
        Identity::Gone | Identity::Other(_) => Ok(false),
        Identity::Unconfirmed(why) => bail!(
            "pid {} from {} is alive, and whether it is the nuthatch dev recorded there cannot \
             be confirmed ({why}), so it is not signalled. Check it with `ps -p {}`; once it is \
             not running, remove {}",
            record.pid,
            record_path.display(),
            record.pid,
            record_path.display()
        ),
    }
}

/// How long a child that is not yet serving gets to finish after SIGTERM.
const TERM_GRACE: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq)]
enum Stopped {
    Exited,
    Killed,
}

/// SIGTERM, as `stop` sends, and SIGKILL only if the child has not exited within [`TERM_GRACE`].
fn stop_child(child: &mut std::process::Child) -> Stopped {
    stop_child_within(child, TERM_GRACE)
}

fn stop_child_within(child: &mut std::process::Child, grace: Duration) -> Stopped {
    if let Ok(pid) = libc::pid_t::try_from(child.id()) {
        // SAFETY: a plain signal to our own child, not yet reaped.
        unsafe { libc::kill(pid, libc::SIGTERM) };
        let until = Instant::now() + grace;
        while Instant::now() < until {
            if let Ok(Some(_)) = child.try_wait() {
                return Stopped::Exited;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    Stopped::Killed
}

fn log_tail(log: &Path, lines: usize) -> String {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// Whether a `/ready` answer means the nest is serving and has polled its chain once.
fn is_ready(status: u16, body: &serde_json::Value) -> bool {
    status == 200
        && body
            .get("last_poll_unixtime")
            .and_then(|v| v.as_u64())
            .is_none_or(|t| t > 0)
}

async fn get_json(client: &reqwest::Client, url: &str) -> Option<(u16, serde_json::Value)> {
    let resp = client.get(url).send().await.ok()?;
    let status = resp.status().as_u16();
    Some((status, resp.json().await.unwrap_or_default()))
}

/// Whether the instance at `url` serves with a first poll behind it. A runtime's root `/ready`
/// carries no poll time of its own, so each mount it lists at `/nests` must report one.
async fn serving(client: &reqwest::Client, url: &str) -> bool {
    let Some((status, body)) = get_json(client, &format!("{url}/ready")).await else {
        return false;
    };
    if !is_ready(status, &body) {
        return false;
    }
    let mounts = match get_json(client, &format!("{url}/nests")).await {
        Some((200, nests)) => nests["nests"].as_array().cloned().unwrap_or_default(),
        // A solo nest has no roster, and its own `/ready` was the answer.
        _ => return true,
    };
    for mount in &mounts {
        let base = match (mount["base_path"].as_str(), mount["name"].as_str()) {
            (Some(path), _) => path.to_string(),
            (None, Some(name)) => format!("/{name}"),
            (None, None) => continue,
        };
        match get_json(client, &format!("{url}{base}/ready")).await {
            Some((status, body))
                if status == 200 && body["last_poll_unixtime"].as_u64().is_some_and(|t| t > 0) => {}
            _ => return false,
        }
    }
    true
}

/// Whether the instance at `url` has indexed a row: `Some(first block)` once its `/ready` (or any
/// mount's, for a runtime) says `has_rows`. The inner option is `first_block_indexed`.
async fn first_rows(client: &reqwest::Client, url: &str) -> Option<Option<u64>> {
    let mut bases = vec![String::new()];
    if let Some((200, nests)) = get_json(client, &format!("{url}/nests")).await {
        bases = nests["nests"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|m| match (m["base_path"].as_str(), m["name"].as_str()) {
                (Some(path), _) => Some(path.to_string()),
                (None, Some(name)) => Some(format!("/{name}")),
                _ => None,
            })
            .collect();
    }
    for base in bases {
        if let Some((200, body)) = get_json(client, &format!("{url}{base}/ready")).await {
            if body["has_rows"].as_bool() == Some(true) {
                return Some(body["first_block_indexed"].as_u64());
            }
        }
    }
    None
}

/// How many blocks a nest at the tip has read without finding a row, from its `/ready`. `None` while it
/// is still reading, once it holds a row, and when it read from deployment: there is no more to read.
fn quiet_window(ready: &serde_json::Value) -> Option<u64> {
    let at_tip = ready["lag_blocks"] == 0 && ready["last_poll_unixtime"].as_u64() > Some(0);
    if !at_tip || ready["has_rows"] != false || ready["history_from_deployment"] != false {
        return None;
    }
    let (from, to) = (
        ready["first_indexed"].as_u64()?,
        ready["last_block"].as_u64()?,
    );
    to.checked_sub(from).map(|span| span + 1)
}

/// Said once while `--wait-rows` waits on a contract that was quiet in the window it read, which
/// otherwise looks like a hang for the whole `--wait-timeout`.
fn quiet_hint(stop: &str, dir: &Path, blocks: u64) -> String {
    use crate::indexer::{start_over, StartOver};
    // A second `--backfill` is ignored while the store holds the blocks already read.
    let further_back = match start_over(dir) {
        StartOver::Remove(paths) => format!("`{stop}`, remove {paths}, and rerun"),
        StartOver::Shared(_) => format!("`{stop}`, and start a fresh nest directory"),
    };
    format!(
        "  no rows yet: the nest is at the tip, and the last {blocks} blocks hold no event of its contracts.\n  \
         Still waiting for a new one. To look further back: Ctrl-C, {further_back} with a larger --backfill."
    )
}

/// Resolve once the foreground `dev` serving at `listen` reports a first indexed row on its own
/// `/ready` (loopback only; any mount's, for a runtime). Used to place the feedback line. Polls
/// every second and never resolves if rows never land: the caller races it against the command.
pub async fn rows_landed(listen: &str) {
    let url = local_url(listen);
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
    else {
        return std::future::pending().await;
    };
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if first_rows(&client, &url).await.is_some() {
            return;
        }
    }
}

/// Start `nuthatch dev` with the same arguments, less `--detach` and `--json`, in its own session,
/// and return once it serves.
pub async fn start(dir: &str, listen: &str, json: bool, wait_rows: Option<Duration>) -> Result<()> {
    let nest = nest_path(dir)?;
    let state = state_dir(&nest)?;
    ensure_private_dir(&state)?;
    let record_path = state.join(RECORD);
    if let Some(r) = read_record(&state) {
        if still_ours(&r, &record_path)? {
            bail!(
                "nuthatch dev is already running for {} (pid {}, {}); `{}` stops it",
                nest.display(),
                r.pid,
                r.url,
                stop_hint(crate::launcher::program(), &nest)
            );
        }
    }
    // Whatever answers `/ready` on a taken port is not this nest, so the bind is checked first.
    if let Err(e) = std::net::TcpListener::bind(listen) {
        if e.kind() == std::io::ErrorKind::AddrInUse {
            return Err(port_in_use(listen, ""));
        }
    }
    let log_path = state.join(LOG);
    let log = create_private_file(&log_path)?;
    let mut args: Vec<std::ffi::OsString> = Vec::new();
    let mut skip_value = false;
    for a in std::env::args_os().skip(1) {
        if std::mem::take(&mut skip_value) {
            continue;
        }
        let text = a.to_string_lossy();
        if text == "--wait-timeout" {
            skip_value = true;
            continue;
        }
        if a == "--detach"
            || a == "--json"
            || a == "--wait-rows"
            || text.starts_with("--wait-timeout=")
        {
            continue;
        }
        args.push(a);
    }
    let exe = std::env::current_exe().context("finding this executable")?;
    let exe = std::fs::canonicalize(&exe).unwrap_or(exe);
    let mut cmd = std::process::Command::new(&exe);
    cmd.args(&args)
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .env("NO_COLOR", "1")
        // Preserve the detached child's explicit opt-in for the bloom check.
        .env("NUTHATCH_DETACHED_CHILD", "1")
        // The parent prints the feedback line once, in the user's terminal; the child's is not wanted.
        .env("NUTHATCH_NO_FEEDBACK", "1");
    {
        use std::os::unix::process::CommandExt as _;
        // SAFETY: setsid is async-signal-safe. A new session has no controlling terminal, so
        // closing the shell that started it sends it no SIGHUP.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
    }
    let mut child = cmd.spawn().context("starting nuthatch dev")?;
    let began = match libc::pid_t::try_from(child.id()).map(process_start) {
        Ok(Ok(Some(t))) => t,
        _ => {
            stop_child(&mut child);
            bail!("could not read when the nuthatch dev just started began, so it was stopped");
        }
    };
    let url = local_url(listen);
    let record = Record {
        pid: child.id(),
        dir: nest.clone(),
        url: url.clone(),
        log: log_path.clone(),
        exe,
        started: began,
    };
    std::fs::write(state.join(RECORD), serde_json::to_vec(&record)?)?;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()?;
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait()? {
            let _ = std::fs::remove_file(state.join(RECORD));
            let err = anyhow::anyhow!(
                "nuthatch dev exited ({status}) before it was serving. The end of {}:\n{}",
                log_path.display(),
                log_tail(&log_path, 20)
            );
            // The child's own status already names its failure class.
            // A bind that lost a race after the pre-check is the same failure.
            let code = if log_tail(&log_path, 20).contains("Address already in use") {
                Code::PortInUse
            } else {
                Code::ALL
                    .into_iter()
                    .find(|c| Some(c.exit_code()) == status.code())
                    .unwrap_or(Code::Error)
            };
            return Err(tag(code, err));
        }
        if serving(&client, &url).await {
            break;
        }
        if started.elapsed() > READY_WITHIN {
            let how = match stop_child(&mut child) {
                Stopped::Exited => "stopped with SIGTERM",
                Stopped::Killed => "killed with SIGKILL, as SIGTERM had not ended it",
            };
            let _ = std::fs::remove_file(state.join(RECORD));
            bail!(
                "nuthatch dev was not serving at {url} after {}s, so it was {how}. The end of {}:\n{}",
                READY_WITHIN.as_secs(),
                log_path.display(),
                log_tail(&log_path, 20)
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let mut rows = None;
    if let Some(within) = wait_rows {
        let waited = Instant::now();
        let mut told = json;
        loop {
            if let Some(status) = child.try_wait()? {
                let _ = std::fs::remove_file(state.join(RECORD));
                bail!(
                    "nuthatch dev exited ({status}) while waiting for its first row. The end of {}:\n{}",
                    log_path.display(),
                    log_tail(&log_path, 20)
                );
            }
            if let Some(first) = first_rows(&client, &url).await {
                rows = Some(first);
                break;
            }
            if !told {
                let ready = get_json(&client, &format!("{url}/ready")).await;
                if let Some(blocks) = ready.and_then(|(_, body)| quiet_window(&body)) {
                    let stop = stop_hint(crate::launcher::program(), &nest);
                    eprintln!("{}", quiet_hint(&stop, Path::new(dir), blocks));
                    told = true;
                }
            }
            if waited.elapsed() > within {
                // The nest is healthy and still indexing, so it is left running.
                return Err(tag(
                    Code::RowsTimeout,
                    anyhow::anyhow!(
                        "nuthatch dev is serving at {url} (pid {}) but indexed no row within {}s \
                         (--wait-timeout). It is still running; the end of {}:\n{}",
                        record.pid,
                        within.as_secs(),
                        log_path.display(),
                        log_tail(&log_path, 20)
                    ),
                ));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    // Without --wait-rows nothing has asked yet, so read `/ready` once rather than print a state nobody
    // checked: a restart over an existing store has rows on the first poll.
    if wait_rows.is_none() {
        rows = first_rows(&client, &url).await;
    }
    let stop = stop_hint(crate::launcher::program(), &nest);
    if json {
        println!(
            "{}",
            serde_json::json!({
                "pid": record.pid,
                "url": url,
                "dir": nest,
                "log": log_path,
                "stop": stop,
                "has_rows": rows.is_some(),
                "first_block_indexed": rows.flatten(),
            })
        );
    } else {
        println!("✓ nuthatch dev is serving at {url} (pid {})", record.pid);
        // A runtime's mounts are each queried by their own directory, so only a single nest gets one.
        if rows.is_some() && nest.join(crate::config::CONFIG_FILE).exists() {
            if let Some(query) = crate::first_query::command(&client, &url, dir).await {
                println!("  query: {query}");
            }
        }
        println!("  log:   {}", log_path.display());
        println!("  stop:  {stop}");
    }
    Ok(())
}

/// The command that stops the detached `dev` for `nest`, as the operator should type it.
fn stop_hint(program: &str, nest: &Path) -> String {
    let path = nest.to_string_lossy();
    let plain = path
        .chars()
        .all(|c| c.is_alphanumeric() || "/._-+".contains(c));
    if plain {
        format!("{program} stop --dir {path}")
    } else {
        format!("{program} stop --dir '{}'", path.replace('\'', r"'\''"))
    }
}

/// The path `dir` names when it no longer exists but a `dev` was recorded for it: a nest removed
/// under its running `dev` still holds the port.
fn removed_nest(dir: &str) -> Option<PathBuf> {
    let path: PathBuf = std::path::absolute(dir).ok()?.components().collect();
    let recorded = state_dir(&path).ok()?.join(RECORD).exists();
    recorded.then_some(path)
}

/// `nuthatch stop`: SIGTERM to the detached `dev` for `dir`, then wait for it to finish.
pub async fn stop(dir: &str, json: bool) -> Result<()> {
    let nest = std::fs::canonicalize(dir).or_else(|e| {
        removed_nest(dir).ok_or_else(|| {
            let e = anyhow::Error::new(e).context(format!("no directory at {dir}"));
            tag(Code::NoNest, e)
        })
    })?;
    let state = state_dir(&nest)?;
    let record_path = state.join(RECORD);
    let record = match read_record(&state) {
        Some(r) if still_ours(&r, &record_path)? => Some(r),
        _ => None,
    };
    let Some(record) = record else {
        let _ = std::fs::remove_file(&record_path);
        return Err(tag(
            Code::NestNotRunning,
            anyhow::anyhow!(not_running_hint(
                &nest,
                &running_devs(),
                crate::launcher::program()
            )),
        ));
    };
    let pid = libc::pid_t::try_from(record.pid).context("pid out of range")?;
    // SAFETY: a plain signal to a pid just identified as the recorded executable.
    if unsafe { libc::kill(pid, libc::SIGTERM) } != 0 {
        bail!("could not signal pid {}", record.pid);
    }
    let started = Instant::now();
    while identify(record.pid, &record.exe, record.started) == Identity::Ours {
        if started.elapsed() > STOP_WITHIN {
            bail!(
                "pid {} is still running {}s after SIGTERM; its log is {}",
                record.pid,
                STOP_WITHIN.as_secs(),
                record.log.display()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = std::fs::remove_file(state.join(RECORD));
    if json {
        println!(
            "{}",
            serde_json::json!({"stopped": record.pid, "dir": nest, "log": record.log})
        );
    } else {
        println!(
            "✓ stopped nuthatch dev (pid {}) for {}",
            record.pid,
            nest.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn stop_hint_names_the_launcher_that_works_on_a_clean_path() {
        let nest = Path::new("/tmp/nest");
        let npx = crate::launcher::program_for(Some("npx"));
        assert_eq!(
            super::stop_hint(npx, nest),
            "npx -y nuthatch-indexer stop --dir /tmp/nest"
        );
        let direct = crate::launcher::program_for(None);
        assert_eq!(
            super::stop_hint(direct, nest),
            "nuthatch stop --dir /tmp/nest"
        );
    }

    use super::*;

    #[test]
    fn the_state_lives_outside_the_nest_and_differs_per_nest() {
        let home = Some(std::ffi::OsString::from("/home/u"));
        let a = state_dir_from(None, home.clone(), Path::new("/n/a")).unwrap();
        let b = state_dir_from(None, home.clone(), Path::new("/n/b")).unwrap();
        assert!(a.starts_with("/home/u/.local/state/nuthatch/dev"), "{a:?}");
        assert_ne!(a, b);
        let xdg = state_dir_from(Some("/x".into()), home, Path::new("/n/a")).unwrap();
        assert!(xdg.starts_with("/x/nuthatch/dev"), "{xdg:?}");
        assert!(state_dir_from(Some("rel".into()), None, Path::new("/n/a")).is_none());
    }

    #[test]
    fn a_directory_that_is_not_a_nest_is_told_to_run_init() {
        let dir = tempfile::tempdir().unwrap();
        let err = nest_path(dir.path().to_str().unwrap())
            .unwrap_err()
            .to_string();
        assert!(err.contains("nuthatch.toml"), "{err}");
        assert!(err.contains("nuthatch init"), "{err}");
        assert!(err.contains("--dir"), "{err}");
    }

    #[test]
    fn a_wildcard_bind_is_asked_on_loopback() {
        assert_eq!(local_url("0.0.0.0:9000"), "http://127.0.0.1:9000");
        assert_eq!(local_url("127.0.0.1:8288"), "http://127.0.0.1:8288");
        assert_eq!(local_url("[::]:8288"), "http://[::1]:8288");
    }

    /// A runtime's root answers 200 before its mounts have polled; `--detach` must not.
    #[tokio::test]
    async fn a_runtime_serves_once_every_mount_has_polled() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;
        let polled = Arc::new(AtomicU64::new(0));
        let p = polled.clone();
        let app = axum::Router::new()
            .route(
                "/ready",
                axum::routing::get(|| async { axum::Json(serde_json::json!({"ready": true})) }),
            )
            .route(
                "/nests",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({"nests": [
                        {"name": "a", "base_path": "/a"}, {"name": "b"}
                    ]}))
                }),
            )
            .route(
                "/a/ready",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({"ready": true, "last_poll_unixtime": 7}))
                }),
            )
            .route(
                "/b/ready",
                axum::routing::get(move || {
                    let t = p.load(Ordering::SeqCst);
                    async move {
                        axum::Json(serde_json::json!({"ready": true, "last_poll_unixtime": t}))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let client = reqwest::Client::new();
        assert!(!serving(&client, &url).await, "mount b has not polled");
        polled.store(9, Ordering::SeqCst);
        assert!(serving(&client, &url).await);
    }

    fn record(pid: u32, dir: &str, url: &str, exe: PathBuf, started: u64) -> Record {
        Record {
            pid,
            dir: dir.into(),
            url: url.into(),
            log: "/l".into(),
            exe,
            started,
        }
    }

    #[test]
    fn a_taken_port_names_the_holder_and_how_to_stop_it() {
        let r = record(4242, "/n/pm", "http://127.0.0.1:8288", "/x".into(), 1);
        let m = port_in_use_message("127.0.0.1:8288", &[&r], "npx -y nuthatch-indexer");
        assert!(m.contains("127.0.0.1:8288 is already in use"), "{m}");
        assert!(m.contains("pid 4242"), "{m}");
        assert!(
            m.contains("npx -y nuthatch-indexer stop --dir /n/pm"),
            "{m}"
        );
        let none = port_in_use_message("127.0.0.1:8288", &[], "nuthatch");
        assert!(none.contains("lsof -i :8288"), "{none}");
    }

    #[test]
    fn a_stop_command_survives_a_shell() {
        let nest = Path::new("/tmp/today's $nest");
        let hint = stop_hint("printf '%s\\n'", nest);
        let out = std::process::Command::new("sh")
            .args(["-c", &hint])
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "stop\n--dir\n/tmp/today's $nest\n",
            "{hint}"
        );
        let r = record(1, "/n/my nest", "http://127.0.0.1:8288", "/x".into(), 1);
        let taken = port_in_use_message("127.0.0.1:8288", &[&r], "nuthatch");
        let elsewhere = not_running_hint(Path::new("/n"), &[r], "nuthatch");
        for m in [taken, elsewhere] {
            assert!(m.contains("`nuthatch stop --dir '/n/my nest'`"), "{m}");
        }
    }

    #[test]
    fn stop_for_another_dir_says_which_dev_is_running() {
        let root = tempfile::tempdir().unwrap();
        let pid = std::process::id();
        let exe = std::env::current_exe().unwrap();
        let began = process_start(pid as libc::pid_t).unwrap().unwrap();
        let live = root.path().join("a");
        std::fs::create_dir(&live).unwrap();
        let r = record(pid, "/n/held", "http://127.0.0.1:8288", exe.clone(), began);
        std::fs::write(live.join(RECORD), serde_json::to_vec(&r).unwrap()).unwrap();
        let dead = root.path().join("b");
        std::fs::create_dir(&dead).unwrap();
        let g = record(pid, "/n/gone", "http://127.0.0.1:8289", exe, began + 1);
        std::fs::write(dead.join(RECORD), serde_json::to_vec(&g).unwrap()).unwrap();

        let others = running_under(root.path());
        assert_eq!(others.len(), 1);
        let m = not_running_hint(Path::new("/n/asked"), &others, "nuthatch");
        assert!(m.contains("running for /n/asked"), "{m}");
        assert!(m.contains(&format!("pid {pid}")), "{m}");
        assert!(m.contains("nuthatch stop --dir /n/held"), "{m}");
        assert!(!m.contains("/n/gone"), "{m}");
        let plain = not_running_hint(Path::new("/n/asked"), &[], "nuthatch");
        assert!(!plain.contains("but these"), "{plain}");
    }

    #[test]
    fn this_process_is_identified_by_its_executable_not_its_name() {
        let pid = std::process::id();
        let exe = std::env::current_exe().unwrap();
        let began = process_start(pid as libc::pid_t).unwrap().unwrap();
        assert_eq!(identify(pid, &exe, began), Identity::Ours);
        let other = identify(pid, Path::new("/usr/bin/true"), began);
        assert!(matches!(other, Identity::Other(_)), "{other:?}");
    }

    /// After a reboot, or once the pid is reused, the pid names a process that started at another
    /// time: that is not the recorded dev, whatever it runs.
    #[test]
    fn a_pid_that_started_at_another_time_is_gone() {
        let pid = std::process::id();
        let exe = std::env::current_exe().unwrap();
        let began = process_start(pid as libc::pid_t).unwrap().unwrap();
        assert_eq!(identify(pid, &exe, began + 1), Identity::Gone);
    }

    /// Another user's process was not started by this one.
    #[test]
    fn another_users_pid_is_gone() {
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let exe = std::env::current_exe().unwrap();
        assert_eq!(identify(1, &exe, 0), Identity::Gone);
    }

    /// A crashed dev nobody reaps stays a zombie; it has exited, and must not block start or stop.
    #[test]
    fn a_zombie_is_gone() {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id();
        let began = process_start(pid as libc::pid_t).unwrap().unwrap_or(0);
        let exe = std::fs::canonicalize("/usr/bin/true").unwrap_or_else(|_| "/bin/true".into());
        let until = Instant::now() + Duration::from_secs(10);
        while process_start(pid as libc::pid_t) != Ok(None) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            process_start(pid as libc::pid_t),
            Ok(None),
            "the child is a zombie"
        );
        assert_eq!(identify(pid, &exe, began), Identity::Gone);
        child.wait().unwrap();
    }

    /// Only a live process of ours whose executable cannot be read is refused.
    #[test]
    fn an_unconfirmed_identity_is_refused_not_signalled() {
        let record = Record {
            pid: 1,
            dir: "/n".into(),
            url: "http://127.0.0.1:1".into(),
            log: "/l".into(),
            exe: "/x".into(),
            started: 0,
        };
        let path = Path::new("/s/dev.json");
        let err = verdict(Identity::Unconfirmed("no".into()), &record, path).unwrap_err();
        assert!(format!("{err:#}").contains("not signalled"), "{err:#}");
        assert!(!verdict(Identity::Gone, &record, path).unwrap());
        assert!(verdict(Identity::Ours, &record, path).unwrap());
    }

    /// The start timeout stops `dev` as `stop` does, by SIGTERM, and kills only what ignores it.
    #[test]
    fn a_child_is_asked_to_stop_before_it_is_killed() {
        let spawn = |script: &str| {
            std::process::Command::new("sh")
                .args(["-c", script])
                .spawn()
                .unwrap()
        };
        let mut polite = spawn("trap 'exit 0' TERM; while :; do sleep 0.05; done");
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(
            stop_child_within(&mut polite, Duration::from_secs(5)),
            Stopped::Exited
        );
        let mut stubborn = spawn("trap '' TERM; while :; do sleep 0.05; done");
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(
            stop_child_within(&mut stubborn, Duration::from_millis(500)),
            Stopped::Killed
        );
    }

    #[test]
    fn a_quiet_window_is_one_read_to_the_tip_without_a_row() {
        let with = |field: &str, value: serde_json::Value| {
            let mut ready = serde_json::json!({
                "lag_blocks": 0, "last_poll_unixtime": 5, "has_rows": false,
                "history_from_deployment": false, "first_indexed": 100, "last_block": 400,
            });
            ready[field] = value;
            quiet_window(&ready)
        };
        assert_eq!(with("ready", true.into()), Some(301));
        assert_eq!(with("lag_blocks", 7.into()), None);
        assert_eq!(with("last_poll_unixtime", 0.into()), None);
        assert_eq!(with("has_rows", true.into()), None);
        // The whole history was read: a larger --backfill has nothing to add.
        assert_eq!(with("history_from_deployment", true.into()), None);
    }

    #[test]
    fn ready_means_serving_with_a_first_poll_behind_it() {
        let polled = serde_json::json!({"ready": true, "last_poll_unixtime": 5});
        let unpolled = serde_json::json!({"ready": true, "last_poll_unixtime": 0});
        assert!(is_ready(200, &polled));
        assert!(!is_ready(200, &unpolled));
        assert!(!is_ready(503, &polled));
        // A runtime's root `/ready` carries no poll time of its own.
        assert!(is_ready(200, &serde_json::json!({"ready": true})));
    }
}
