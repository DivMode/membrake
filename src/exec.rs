//! `membrake exec -- COMMAND ...`: asks the daemon for a turn, waits for the go-ahead, runs
//! the command, and reports how it ended.
//!
//! The client retries while the live broker keeps publishing samples. If a queued
//! connection drops, it has a bounded window to rejoin. Nested commands run directly
//! while the client that admitted them is still running.
//!
//! The command runs in a process group of its own (the job the brake freezes and the queue
//! measures), at the caller's own priority: no nice, no QoS clamp. A clamp put admitted work
//! on the efficiency cores and stretched its timers. A 20 ms sleep took 65–95 ms, a CPU
//! loop took 1.5–2.8 times as long, and wall-clock-paced tests failed on an idle Mac.
//! The child gets EOF on the caller's controlling terminal. Pipes and files pass through.
//! The exit code is the command's: 128 plus the signal if it dies of one, 127 for a
//! command that is missing, and 126 for a command that cannot run.
//! `--run-timeout` begins after launch, pauses while the leader is stopped, and exits 124
//! after stopping the command's group.
//!
//! When the command has exited, whatever it left running in that group is stopped if the job
//! was interrupted (a signal was passed on to it, or the command died of one) or `--reap` was
//! given: `SIGTERM` to the group, then `SIGKILL` if anything is left after `REAP_GRACE`, until
//! the group is empty or `KILL_WAIT` has passed. Without either, one line on stderr says the
//! group still has processes and they are left alone. The group is the one this process
//! created when it started the command, never one it looked up; its number stays the command's
//! throughout, because the command is reaped only afterwards (see "What the command leaves
//! running"). Whether anything is left is read from one kernel list of the group's pids (see
//! `listed`), so a member that forks and exits cannot hide its child; a group that keeps forking
//! faster than it is stopped may still outlast `KILL_WAIT`, and is then reported. A process that
//! left the group (`setsid`, `setpgid`) is not followed. Stopping a
//! job's leftovers is this, so that scripts and agents never search the process table for them
//! (nix-config issue 270: on 2026-11-11 such a search reached every process group).

use crate::jobs;
use crate::queue::{RequestClass, WaitReason, WaitTimes};
use crate::wire::{self, Completion, Message, Reply};
use std::ffi::{CString, OsStr, OsString};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// Set in admitted commands so nested calls remain part of the same reservation.
pub const ADMITTED: &str = "MEMBRAKE_ADMITTED";
/// How long the daemon has to answer a request at all. Waiting for a turn takes as long as it
/// takes, but a daemon that never says even where the request stands is broken. After the
/// first answer the limit is `wire::SILENCE` between lines, which the daemon's keep-alive
/// (`wire::KEEP_ALIVE`) never lets a running daemon reach.
const FIRST_ANSWER: Duration = Duration::from_secs(10);
/// How often a waiting client looks up from the socket to see whether it was signalled.
const LOOK_UP: Duration = Duration::from_millis(250);
/// How long a disconnected queued client has to get a new turn or place in line.
const RECONNECT_LIMIT: Duration = Duration::from_secs(30);
/// Where a shell looks for a program when `PATH` is not set.
const DEFAULT_PATH: &str = "/usr/bin:/bin";

pub struct Args {
    /// What the queue shows for this command; its signature if None.
    pub label: Option<String>,
    pub class: RequestClass,
    pub socket: PathBuf,
    pub command: Vec<OsString>,
    /// Stop what the command leaves running in its group when it ends, even when nothing
    /// interrupted it.
    pub reap: bool,
    pub run_timeout: Option<RunTimeout>,
}

#[derive(Clone)]
pub struct RunTimeout {
    duration: Duration,
    text: String,
}

impl std::str::FromStr for RunTimeout {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const INVALID: &str =
            "expected a positive whole number of seconds, or a number with s, m or h";
        let (number, unit) = match text.as_bytes().last() {
            Some(b's') => (&text[..text.len() - 1], 1),
            Some(b'm') => (&text[..text.len() - 1], 60),
            Some(b'h') => (&text[..text.len() - 1], 3600),
            _ => (text, 1),
        };
        if !number.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(INVALID);
        }
        let seconds = number
            .parse::<u64>()
            .ok()
            .and_then(|number| number.checked_mul(unit))
            .filter(|&seconds| seconds > 0)
            .ok_or(INVALID)?;
        Ok(Self {
            duration: Duration::from_secs(seconds),
            text: text.into(),
        })
    }
}

/// The client that started an admitted command, distinguished from a later user of its pid.
struct Admission {
    pid: i32,
    start_us: u64,
}

impl Admission {
    fn parse(text: &str) -> Option<Self> {
        let (pid, start_us) = text.split_once(':')?;
        let pid = pid.parse().ok()?;
        let start_us = start_us.parse().ok()?;
        (pid > 0 && start_us > 0).then_some(Self { pid, start_us })
    }

    /// A command that switched to another user cannot read its admitting client (macOS answers
    /// EPERM for another uid's process); a process that exists is then taken to be it.
    fn is_live(&self) -> bool {
        match jobs::probe(self.pid) {
            jobs::Probe::Found(client) => !client.zombie && client.start_us == self.start_us,
            jobs::Probe::Unreadable(e) => e.kind() == io::ErrorKind::PermissionDenied,
            jobs::Probe::Gone => false,
        }
    }
}

/// Best-effort stderr line. Not `eprintln!`, which panics when stderr is closed.
fn say(message: &str) {
    let _ = writeln!(io::stderr(), "membrake: {message}");
}

// ---------------------------------------------------------------------------------------
// Signals

/// A signal that arrived before there was a command to pass it to.
static PENDING: AtomicI32 = AtomicI32::new(0);
/// The command's process group, once it runs.
static GROUP: AtomicI32 = AtomicI32::new(0);
/// Set once a signal has been passed on to the command's group: the job was interrupted.
static FORWARDED: AtomicBool = AtomicBool::new(false);

extern "C" fn on_signal(sig: libc::c_int) {
    let group = GROUP.load(Ordering::SeqCst);
    if group > 0 {
        // SAFETY: killpg is async-signal-safe.
        unsafe { libc::killpg(group, sig) };
        FORWARDED.store(true, Ordering::SeqCst);
    } else {
        PENDING.store(sig, Ordering::SeqCst);
    }
}

/// SIGINT, SIGTERM and SIGHUP go to the command's whole group (the terminal and an outer
/// killer reach only this process, not the group the command leads). No SA_RESTART, so a
/// client waiting for its turn wakes at once. A signal that was ignored stays ignored, as it
/// would be for the command itself (`nohup`, a shell's background command).
fn install_signal_handlers() {
    for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        // SAFETY: zeroed sigactions, read and then set with a handler that only touches atomics.
        unsafe {
            let mut old: libc::sigaction = std::mem::zeroed();
            if libc::sigaction(sig, std::ptr::null(), &mut old) == 0
                && old.sa_sigaction == libc::SIG_IGN
            {
                continue;
            }
            let mut new: libc::sigaction = std::mem::zeroed();
            new.sa_sigaction = on_signal as extern "C" fn(libc::c_int) as usize;
            libc::sigemptyset(&mut new.sa_mask);
            libc::sigaction(sig, &new, std::ptr::null_mut());
        }
    }
}

// ---------------------------------------------------------------------------------------
// Asking for a turn

const UNEXPECTED: &str = "the daemon sent something unexpected";

/// Why the wait ended without a go-ahead.
enum Stopped {
    Unavailable(String),
    /// This connection dropped after the daemon assigned it a place in line.
    Disconnected(String),
    Refused(String),
    /// This process was signalled while it waited: it never ran anything.
    Signalled(i32),
}

struct Reconnect {
    deadline: Instant,
    backoff: Duration,
}

impl Reconnect {
    fn remaining(&self) -> Result<Duration, Stopped> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            Err(Stopped::Unavailable("the reconnect window expired".into()))
        } else {
            Ok(remaining)
        }
    }
}

/// A turn granted within this long is not worth a line.
const QUIET: Duration = Duration::from_secs(2);

/// Where this client's wait went, by the reasons the daemon gave it.
struct Waited {
    asked: Instant,
    times: WaitTimes,
    /// The latest reason and need, and since when they hold.
    reason: WaitReason,
    need: u64,
    since: Instant,
}

impl Waited {
    fn new() -> Self {
        let asked = Instant::now();
        Self {
            asked,
            times: WaitTimes::default(),
            reason: WaitReason::Unspecified,
            need: 0,
            since: asked,
        }
    }

    /// Charges the time since the last reason to it; `reason` holds from now on.
    fn told(&mut self, reason: WaitReason, need: u64) {
        let now = Instant::now();
        self.times
            .add(self.reason, (now - self.since).as_secs_f64(), self.need);
        (self.reason, self.need, self.since) = (reason, need, now);
    }

    /// Once the turn is granted: the line saying where a wait of at least `QUIET` went.
    fn admitted_line(&mut self) -> Option<String> {
        self.told(WaitReason::Unspecified, 0);
        let waited = self.asked.elapsed();
        (waited >= QUIET).then(|| {
            format!(
                "admitted after {:.0}s; waited {}",
                waited.as_secs_f64(),
                self.times
            )
        })
    }
}

/// The line printed whenever the position or reason changes, after `QUIET`.
fn queued_line(position: usize, need: u64, reason: WaitReason) -> String {
    let gib = |bytes| bytes as f64 / (1u64 << 30) as f64;
    match reason {
        WaitReason::Unspecified => format!(
            "queued for memory (position {position}, needs {:.1} GiB)",
            gib(need)
        ),
        WaitReason::Tight | WaitReason::Frozen | WaitReason::Measuring => {
            format!("queued (position {position}): {reason}")
        }
        _ => format!(
            "queued (position {position}): {reason}, needs {:.1} GiB",
            gib(need)
        ),
    }
}

fn connect_error(socket: &Path, e: &io::Error) -> String {
    match e.kind() {
        io::ErrorKind::NotFound => {
            format!("no daemon is listening on {}", socket.display())
        }
        io::ErrorKind::PermissionDenied => format!("no permission to use {}", socket.display()),
        _ => format!("{}: {e}", socket.display()),
    }
}

/// Asks for a turn and waits for `GO`. Prints a line whenever the position changes. Gives up on
/// a daemon that says nothing for too long: `FIRST_ANSWER` for the first line, `wire::SILENCE`
/// after each line. Each reason the daemon gives is charged to `waited`.
fn wait_for_turn(
    socket: &Path,
    request: &Message,
    liveness: &mut Liveness,
    reconnect: &mut Option<Reconnect>,
    waited: &mut Waited,
) -> Result<UnixStream, Stopped> {
    let sig = PENDING.load(Ordering::SeqCst);
    if sig != 0 {
        return Err(Stopped::Signalled(sig));
    }
    if let Some(retry) = reconnect.as_ref() {
        retry.remaining()?;
    }
    let mut stream =
        UnixStream::connect(socket).map_err(|e| Stopped::Unavailable(connect_error(socket, &e)))?;
    // Older brokers can send a refusal while the request is being written.
    if let Err(e) = stream.set_read_timeout(Some(LOOK_UP))
        && e.raw_os_error() != Some(libc::EINVAL)
    {
        return Err(Stopped::Unavailable(e.to_string()));
    }
    if let Err(e) = stream.write_all(request.line().as_bytes())
        && !matches!(
            e.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        )
    {
        return Err(Stopped::Unavailable(e.to_string()));
    }

    let asked = Instant::now();
    let silence = wire::timing().silence;
    // When the daemon last said anything.
    let mut heard = asked;
    let mut told = false;
    let mut position = None;
    let mut shown = None;
    let mut shown_text = String::new();
    let mut input = Vec::new();
    let mut read_timeout = LOOK_UP;
    loop {
        let sig = PENDING.load(Ordering::SeqCst);
        if sig != 0 {
            return Err(Stopped::Signalled(sig));
        }
        let remaining = reconnect.as_ref().map(Reconnect::remaining).transpose()?;
        while let Some(line) = wire::take_line(&mut input) {
            heard = Instant::now();
            match Reply::parse(&line) {
                Some(Reply::Go) => return Ok(stream),
                Some(Reply::Queued {
                    position: now,
                    need,
                    reason,
                }) => {
                    *reconnect = None;
                    told = true;
                    position = Some((now, need, reason));
                    waited.told(reason, need);
                }
                Some(Reply::Error(why))
                    if why == wire::TOO_MANY_CLIENTS || why == wire::NOT_SCHEDULING =>
                {
                    return Err(Stopped::Unavailable(why));
                }
                Some(Reply::Error(why)) => return Err(Stopped::Refused(why)),
                None => return Err(Stopped::Refused(UNEXPECTED.into())),
            }
        }
        if let Some(failure) = liveness.failure(socket, false) {
            let why = liveness.describe(socket, failure);
            return Err(if told && failure == LivenessFailure::Offline {
                Stopped::Disconnected(why)
            } else if reconnect.is_some() {
                Stopped::Unavailable(why)
            } else {
                Stopped::Refused(why)
            });
        }
        if let Some((now, need, reason)) = position
            && asked.elapsed() >= QUIET
            && shown != position
        {
            shown = position;
            let text = queued_line(now, need, reason);
            if shown_text != text {
                say(&text);
                shown_text = text;
            }
        }
        if !told && heard.elapsed() > FIRST_ANSWER {
            return Err(Stopped::Unavailable("the daemon did not answer".into()));
        }
        if told && heard.elapsed() > silence {
            return Err(Stopped::Unavailable("the daemon stopped answering".into()));
        }
        if input.len() > wire::MAX_LINE {
            return Err(Stopped::Refused(UNEXPECTED.into()));
        }
        let timeout = remaining
            .filter(|_| reconnect.is_some())
            .map_or(LOOK_UP, |remaining| remaining.min(LOOK_UP));
        if timeout != read_timeout {
            stream
                .set_read_timeout(Some(timeout))
                .map_err(|e| Stopped::Unavailable(e.to_string()))?;
            read_timeout = timeout;
        }
        let dropped = |why| {
            if told {
                Stopped::Disconnected(why)
            } else {
                Stopped::Unavailable(why)
            }
        };
        let mut chunk = [0u8; 256];
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(dropped("the daemon closed the connection".into()));
            }
            Ok(n) => input.extend_from_slice(&chunk[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Err(e) => return Err(dropped(e.to_string())),
        }
    }
}

// ---------------------------------------------------------------------------------------
// Running the command

/// What a shell would say, and exit with, when it cannot start a program.
struct NotRun {
    code: i32,
    why: String,
}

impl NotRun {
    fn of(errno: i32) -> NotRun {
        if errno == libc::ENOENT {
            NotRun {
                code: 127,
                why: "command not found".into(),
            }
        } else {
            NotRun {
                code: 126,
                why: io::Error::from_raw_os_error(errno).to_string(),
            }
        }
    }
}

/// The programs to try for `name`: itself if it has a directory, else it in every directory
/// of `PATH`, in order.
fn candidates(name: &OsStr, path: Option<&OsStr>) -> Vec<PathBuf> {
    if name.as_bytes().contains(&b'/') {
        return vec![PathBuf::from(name)];
    }
    let path = path.unwrap_or(OsStr::new(DEFAULT_PATH));
    path.as_bytes()
        .split(|&b| b == b':')
        .map(|dir| match dir {
            [] => Path::new(".").join(name),
            dir => Path::new(OsStr::from_bytes(dir)).join(name),
        })
        .collect()
}

fn c_string(text: &OsStr) -> Result<CString, NotRun> {
    CString::new(text.as_bytes()).map_err(|_| NotRun {
        code: 126,
        why: "an argument contains a NUL byte".into(),
    })
}

/// Recognises watch mode from argv, including when a package runner names the tool.
fn watcher_hint(command: &[OsString]) -> Option<&'static str> {
    let (program, args) = command.split_first()?;
    let program = Path::new(program).file_name().and_then(OsStr::to_str);
    let watch = args.iter().any(|arg| {
        arg == "--watch"
            || arg
                .as_bytes()
                .strip_prefix(b"--watch=")
                .is_some_and(|value| value != b"false")
    });
    // A package runner's own options (`pnpm --filter web exec vitest`) come before its
    // subcommand, so the tool is whatever follows the first `run`, `exec`, `x` or `dlx`.
    let subcommand = |names: &[&str]| {
        args.iter()
            .position(|arg| arg.to_str().is_some_and(|arg| names.contains(&arg)))
            .map(|at| &args[at + 1..])
    };
    let invoked = match program {
        Some("bun") => subcommand(&["run", "x"]),
        Some("npm" | "pnpm" | "yarn") => subcommand(&["exec", "dlx"]),
        Some("bunx" | "npx") => Some(args),
        _ => None,
    }
    .unwrap_or(command);
    let invoked = match invoked {
        [separator, rest @ ..] if separator == "--" => rest,
        _ => invoked,
    };
    if let Some((tool, args)) = invoked.split_first() {
        let tool = Path::new(tool).file_name().and_then(OsStr::to_str);
        let first = args.first().and_then(|arg| arg.to_str());
        let short_watch = args.iter().any(|arg| arg == "-w");
        match tool {
            Some("vitest") if watch || short_watch || matches!(first, Some("watch" | "dev")) => {
                return Some("use `vitest run` (or `vitest --run`) without watch flags");
            }
            Some("tsc") if watch || short_watch => {
                return Some("remove the watch flag, for example `tsc --noEmit`");
            }
            Some("cargo") if first == Some("watch") => {
                return Some("run the Cargo subcommand directly, for example `cargo check`");
            }
            _ => {}
        }
    }
    watch.then_some(if program == Some("bun") {
        "remove --watch from the Bun command, for example `bun run script.ts`"
    } else {
        "remove --watch to run once"
    })
}

/// Starts the command as the leader of a new process group, at the caller's priority, with
/// the new admission in its environment. Returns its pid, which is also its group, and the
/// time at which `posix_spawn` returned successfully. Looks up the program the way a shell
/// does, trying each directory of `PATH`.
fn spawn(command: &[OsString], admission: Option<Admission>) -> Result<(i32, Instant), NotRun> {
    let argv = command
        .iter()
        .map(|a| c_string(a))
        .collect::<Result<Vec<_>, _>>()?;
    let mut env: Vec<(OsString, OsString)> =
        std::env::vars_os().filter(|(k, _)| k != ADMITTED).collect();
    if let Some(admission) = admission {
        env.push((
            ADMITTED.into(),
            format!("{}:{}", admission.pid, admission.start_us).into(),
        ));
    }
    let envp = env
        .into_iter()
        .map(|(mut name, value)| {
            name.push("=");
            name.push(value);
            c_string(&name)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let pointers = |strings: &[CString]| -> Vec<*mut libc::c_char> {
        strings
            .iter()
            .map(|s| s.as_ptr().cast_mut())
            .chain([std::ptr::null_mut()])
            .collect()
    };
    let (argv_ptrs, envp_ptrs) = (pointers(&argv), pointers(&envp));
    let path = std::env::var_os("PATH");

    let mut attr: libc::posix_spawnattr_t = std::ptr::null_mut();
    // SAFETY: standard posix_spawn attribute setup; `attr` is destroyed on every path below.
    let rc = unsafe { libc::posix_spawnattr_init(&mut attr) };
    if rc != 0 {
        return Err(NotRun::of(rc));
    }
    let mut actions: libc::posix_spawn_file_actions_t = std::ptr::null_mut();
    // SAFETY: both spawn objects are local to this call and destroyed after use.
    let rc = unsafe { libc::posix_spawn_file_actions_init(&mut actions) };
    if rc != 0 {
        unsafe { libc::posix_spawnattr_destroy(&mut attr) };
        return Err(NotRun::of(rc));
    }
    let outcome = (|| {
        // SAFETY: the spawn objects are initialised, the path is NUL-terminated and
        // the signal sets are initialised before use.
        unsafe {
            // The new process group is in the background on our controlling terminal.
            // Reading it would stop the job with SIGTTIN. Only change the child's stdin.
            if libc::tcgetpgrp(libc::STDIN_FILENO) != -1 {
                let rc = libc::posix_spawn_file_actions_addopen(
                    &mut actions,
                    libc::STDIN_FILENO,
                    c"/dev/null".as_ptr(),
                    libc::O_RDONLY,
                    0,
                );
                if rc != 0 {
                    return Err(NotRun::of(rc));
                }
            }
            let mut default_signals: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut default_signals);
            // Rust ignores SIGPIPE, and an ignored signal stays ignored across exec.
            libc::sigaddset(&mut default_signals, libc::SIGPIPE);
            let mut no_signals: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut no_signals);
            let flags = libc::POSIX_SPAWN_SETPGROUP
                | libc::POSIX_SPAWN_SETSIGDEF
                | libc::POSIX_SPAWN_SETSIGMASK;
            let rc = libc::posix_spawnattr_setflags(&mut attr, flags as libc::c_short)
                | libc::posix_spawnattr_setpgroup(&mut attr, 0)
                | libc::posix_spawnattr_setsigdefault(&mut attr, &default_signals)
                | libc::posix_spawnattr_setsigmask(&mut attr, &no_signals);
            if rc != 0 {
                return Err(NotRun::of(rc));
            }
        }
        let mut refused = None;
        let mut last = libc::ENOENT;
        for program in candidates(&command[0], path.as_deref()) {
            let program = c_string(program.as_os_str())?;
            let mut pid: libc::pid_t = 0;
            // SAFETY: the strings and the pointer arrays outlive the call, which copies them.
            let rc = unsafe {
                libc::posix_spawn(
                    &mut pid,
                    program.as_ptr(),
                    &actions,
                    &attr,
                    argv_ptrs.as_ptr(),
                    envp_ptrs.as_ptr(),
                )
            };
            match rc {
                0 => return Ok((pid, Instant::now())),
                libc::ENOENT | libc::ENOTDIR => last = rc,
                _ => refused = refused.or(Some(rc)),
            }
        }
        Err(NotRun::of(refused.unwrap_or(last)))
    })();
    // SAFETY: both objects were initialised above and are destroyed exactly once.
    unsafe {
        libc::posix_spawn_file_actions_destroy(&mut actions);
        libc::posix_spawnattr_destroy(&mut attr);
    }
    outcome
}

/// How often to look again while observing the command's stop or resume.
const CHILD_LOOK: Duration = Duration::from_millis(50);

/// Checks whether the command has exited without reaping it. A zombie keeps its pid, and so
/// its group's number, until `release` collects it. If it exited, reports whether by signal.
fn wait_for_exit(pid: i32, nonblocking: bool) -> Result<Option<bool>, String> {
    let options = libc::WEXITED | if nonblocking { libc::WNOHANG } else { 0 };
    loop {
        match wait_status(pid, options)? {
            Some(libc::CLD_EXITED) => return Ok(Some(false)),
            Some(libc::CLD_KILLED | libc::CLD_DUMPED) => return Ok(Some(true)),
            _ if nonblocking => return Ok(None),
            // Darwin can report CLD_STOPPED even with WEXITED alone. WNOWAIT leaves that
            // status available, so back off before checking again for a real exit.
            _ => std::thread::sleep(CHILD_LOOK),
        }
    }
}

/// Observe the child directly without consuming its status. `waitpid` with stop and
/// continue flags can reap a child that has exited, releasing the group's number too early.
fn wait_status(pid: i32, options: libc::c_int) -> Result<Option<libc::c_int>, String> {
    loop {
        // SAFETY: zeroed siginfo is a valid out-parameter.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: `info` outlives the call.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                options | libc::WNOWAIT,
            )
        };
        if rc == 0 {
            // Darwin can report CLD_CONTINUED with a zero PID when the child catches SIGCONT.
            // When WNOHANG finds no event, the zeroed buffer's code stays zero.
            return Ok((info.si_code != 0).then_some(info.si_code));
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e.to_string());
        }
    }
}

/// Returns `None` for expiry or `Some` for an exit, with whether it was by signal.
/// Stopped intervals are measured from the observations of stop and resume.
fn wait_for_run(pid: i32, started: Instant, limit: Duration) -> Result<Option<bool>, String> {
    let mut elapsed = Duration::ZERO;
    let mut observed = started;
    let mut stopped = false;
    loop {
        let status = wait_status(
            pid,
            libc::WEXITED | libc::WSTOPPED | libc::WCONTINUED | libc::WNOHANG,
        )?;
        let now = Instant::now();
        if !stopped {
            elapsed += now.duration_since(observed);
        }
        observed = now;
        match status {
            Some(libc::CLD_EXITED) => return Ok(Some(false)),
            Some(libc::CLD_KILLED | libc::CLD_DUMPED) => return Ok(Some(true)),
            Some(libc::CLD_STOPPED) => stopped = true,
            Some(libc::CLD_CONTINUED) => stopped = false,
            _ => {}
        }
        if stopped {
            std::thread::sleep(CHILD_LOOK);
        } else {
            let remaining = limit.saturating_sub(elapsed);
            if remaining.is_zero() {
                return Ok(None);
            }
            std::thread::sleep(remaining.min(CHILD_LOOK));
        }
    }
}

/// Collects the command, releasing the hold on its group's number, and returns its status and usage.
/// The group is unpublished first, so no signal handler sends to the number after this.
fn release(pid: i32) -> (i32, Option<libc::rusage>) {
    GROUP.store(0, Ordering::SeqCst);
    let mut status = 0;
    // SAFETY: wait4 populates this out-parameter for the child we started.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    loop {
        // SAFETY: both out-parameters are valid for the duration of the call.
        let rc = unsafe { libc::wait4(pid, &mut status, 0, &mut usage) };
        if rc == pid {
            break;
        }
        if rc < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            say(&format!(
                "cannot wait for the command: {}",
                io::Error::last_os_error()
            ));
            return (1, None);
        }
    }
    let code = if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else if libc::WIFSIGNALED(status) {
        128 + libc::WTERMSIG(status)
    } else {
        1
    };
    (code, Some(usage))
}

// ---------------------------------------------------------------------------------------
// What the command leaves running
//
// The group's number cannot go to anyone else while this runs. The command's process, which
// leads the group, is still running or is an unreaped zombie here (`wait_for_exit`). XNU keeps
// a zombie in the pid hash and in its group until its parent reaps it: `forkproc` rejects
// a pid that `phash_find_locked`, `pghash_exists_locked` or `session_find_locked` finds, and
// `reap_child_locked` is where `phash_remove_locked` and `pgrp_leave_locked` happen
// (bsd/kern/kern_fork.c, kern_exit.c). So no new process, and no new group, takes the number,
// and every signal below, and every one the handler passes on meanwhile, reaches only the
// command's group. `release` reaps it only afterwards, unpublishing the group first.

/// How long the group's leftovers have between `SIGTERM` and `SIGKILL`.
const REAP_GRACE: Duration = Duration::from_secs(10);
/// How long `SIGKILL` is repeated, for members forked after a previous one went out.
const KILL_WAIT: Duration = Duration::from_secs(2);
/// How often the group is looked at while they stop.
const REAP_LOOK: Duration = Duration::from_millis(100);

/// What the kernel lists in the command's group besides the held leader.
#[derive(Debug, PartialEq)]
enum Listed {
    /// Only the held leader: nothing else is in the group.
    Leader,
    /// This many other pids, live or exited and not yet reaped by their own parents.
    Others(usize),
    /// The kernel could not list the group.
    Unknown,
}

/// The group as one `proc_listpgrppids` call lists it. XNU fills that list while holding
/// `proc_list_lock` and includes exited members (zombies) (bsd/kern/proc_info.c,
/// `PROC_PGRP_ONLY`), so a member that forks and exits cannot hide its child: the child is
/// listed, and so is the member until its own parent reaps it. Nothing listed is filtered out
/// afterwards; an exited member only delays "only the leader" until it is reaped, which is the
/// safe side. The one limit is the kernel's own: it sizes the list before taking the lock, so a
/// group that grows by more than about 20 processes in between could be listed short.
fn listed(group: i32) -> Listed {
    let mut inspector = jobs::Inspector::new();
    match inspector.pids(group) {
        Ok(pids) => match pids.iter().filter(|&&pid| pid != group).count() {
            0 => Listed::Leader,
            n => Listed::Others(n),
        },
        Err(_) => Listed::Unknown,
    }
}

/// True when the group has a member this user may signal (`killpg` with signal 0). Only for the
/// wording of the line that leaves a group alone.
fn signallable(group: i32) -> bool {
    // SAFETY: signal 0 delivers nothing.
    unsafe { libc::killpg(group, 0) == 0 }
}

/// Waits up to `limit` for the group to list only the exited leader, calling `each` before
/// every wait. After a timeout, the leader may still be running when cleanup begins.
fn emptied(group: i32, mut leader_exited: bool, limit: Duration, mut each: impl FnMut()) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        // Once the leader exits it cannot fork between the wait and the group snapshot.
        leader_exited = leader_exited || matches!(wait_for_exit(group, true), Ok(Some(_)));
        if leader_exited && listed(group) == Listed::Leader {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        each();
        std::thread::sleep(REAP_LOOK);
    }
}

fn signal_group(group: i32, sig: libc::c_int) {
    // SAFETY: the command's group, its number held by the unreaped leader (see above).
    unsafe { libc::killpg(group, sig) };
}

/// The signals passed on to the command (`install_signal_handlers`), as a set.
fn passed_on() -> libc::sigset_t {
    // SAFETY: an initialised, then filled, signal set.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
            libc::sigaddset(&mut set, sig);
        }
        set
    }
}

/// Blocks the signals passed on to the command, on top of whatever is blocked already, and
/// gives the mask as it was, for `restore_signals`.
fn hold_signals() -> libc::sigset_t {
    let set = passed_on();
    // SAFETY: both sets are initialised; the kernel fills `old`.
    unsafe {
        let mut old: libc::sigset_t = std::mem::zeroed();
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, &mut old);
        old
    }
}

/// Puts back the mask `hold_signals` found: a signal the caller had blocked stays blocked.
fn restore_signals(old: &libc::sigset_t) {
    // SAFETY: `old` came from `pthread_sigmask`.
    unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, old, std::ptr::null_mut()) };
}

/// True when one of the signals passed on to the command is pending only because
/// `hold_signals` blocked it: one the caller had blocked itself was never going to interrupt.
fn signal_pending(before: &libc::sigset_t) -> bool {
    // SAFETY: zeroed, then filled by the kernel.
    unsafe {
        let mut pending: libc::sigset_t = std::mem::zeroed();
        libc::sigpending(&mut pending);
        [libc::SIGINT, libc::SIGTERM, libc::SIGHUP]
            .iter()
            .any(|&sig| {
                libc::sigismember(&pending, sig) == 1 && libc::sigismember(before, sig) == 0
            })
    }
}

/// Stops the group on a timeout, or deals with leftovers after the command has exited.
/// `stop`: the job was interrupted, or `--reap` was given. When it leaves the group alone it
/// returns with forwarded signals blocked until `run_command` reaps the leader.
fn reap(group: i32, stop: bool, timeout: Option<&RunTimeout>) -> Option<libc::sigset_t> {
    let leader_exited = timeout.is_none();
    let first = leader_exited.then(|| listed(group));
    if first == Some(Listed::Leader) {
        return None;
    }
    // The decision to leave the group alone is made with the signals that would interrupt the
    // job blocked, and one already pending counts: a signal cannot arrive between the decision
    // and acting on it. If the group is left, they stay blocked until the command is reaped
    // and the group unpublished (`release`), so none is passed on to it afterwards either.
    if !stop && let Some(first) = first {
        let before = hold_signals();
        if !FORWARDED.load(Ordering::SeqCst) && !signal_pending(&before) {
            say(&if first == Listed::Unknown {
                format!(
                    "the command ended; its process group {group} could not be listed; left alone"
                )
            } else if signallable(group) {
                format!(
                    "the command ended, but its process group {group} still has processes \
                     running; left alone (--reap stops them when the command ends)"
                )
            } else {
                format!(
                    "the command ended, but its process group {group} still lists processes \
                     this user cannot signal, or that have exited; left alone"
                )
            });
            return Some(before);
        }
        restore_signals(&before);
    }
    let report = |outcome: &str| {
        if let Some(timeout) = timeout {
            say(&format!(
                "run time limit {} reached; {outcome}",
                timeout.text
            ));
        } else {
            say(outcome);
        }
    };
    let stopped = |escalated| {
        if timeout.is_some() {
            report("stopped the command");
        } else if escalated {
            report(&format!(
                "stopped what the command left running in its process group (SIGTERM, then SIGKILL \
                 after {} s)",
                REAP_GRACE.as_secs()
            ));
        } else {
            report("stopped what the command left running in its process group (SIGTERM)");
        }
    };
    // Stopping always goes the whole way: whatever the group holds, or whether it can be read,
    // it gets SIGTERM, then SIGKILL after the grace. Only the exited leader can be left.
    signal_group(group, libc::SIGTERM);
    if emptied(group, leader_exited, REAP_GRACE, || {}) {
        stopped(false);
        return None;
    }
    // Again at every look: a member may fork after a SIGKILL has gone out to the others.
    signal_group(group, libc::SIGKILL);
    if emptied(group, leader_exited, KILL_WAIT, || {
        signal_group(group, libc::SIGKILL)
    }) {
        stopped(true);
        return None;
    }
    let leader_exited = leader_exited || matches!(wait_for_exit(group, true), Ok(Some(_)));
    match listed(group) {
        Listed::Others(n) => report(&format!(
            "after SIGTERM and {} s of SIGKILL the command's process group {group} still lists \
             {n} other process(es); left",
            KILL_WAIT.as_secs()
        )),
        Listed::Unknown => report(&format!(
            "after SIGTERM and SIGKILL the command's process group {group} could not be listed; \
             whether anything is left is not known"
        )),
        Listed::Leader if leader_exited => stopped(true),
        Listed::Leader => report(&format!(
            "after SIGTERM and SIGKILL the command's process group {group} still has its leader; left"
        )),
    }
    None
}

// ---------------------------------------------------------------------------------------
// The line to the daemon while the command runs

/// The connection the command's end is reported on.
struct Link {
    stream: Option<UnixStream>,
    /// The command has ended: nothing is reported after `DONE`, and no connection is made.
    ended: bool,
}

fn lock(link: &Mutex<Link>) -> MutexGuard<'_, Link> {
    link.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Writes `message` on the current connection, if there is one. `DONE` ends the link.
fn tell(link: &Mutex<Link>, message: Message) {
    let mut link = lock(link);
    link.ended |= matches!(message, Message::Done(..));
    if let Some(stream) = link.stream.as_mut()
        && stream.write_all(message.line().as_bytes()).is_err()
    {
        link.stream = None;
    }
}

/// Runs on a thread of its own while the command runs. A daemon that goes away (it restarted)
/// forgets the command, and the queue would start other work beside it as though it were not
/// there. So when the connection drops, this connects again, backing off from 250 ms to 4 s, and
/// sends `resume`: the request and the command's group. It stops when the command has ended, or
/// when a daemon answers with an error, which it says once.
fn keep_link(link: &Mutex<Link>, socket: &Path, resume: &str) {
    loop {
        let reader = lock(link).stream.as_ref().map(UnixStream::try_clone);
        match reader {
            Some(Ok(reader)) => {
                if let Some(why) = refusal(reader) {
                    if !lock(link).ended {
                        say(&format!(
                            "the daemon no longer counts the running command: {why}"
                        ));
                    }
                    return;
                }
            }
            Some(Err(_)) => return,
            // The last write failed: the daemon went away before it was told anything.
            None => {}
        }
        let mut backoff = Duration::from_millis(250);
        loop {
            std::thread::sleep(backoff);
            let mut link = lock(link);
            if link.ended {
                return;
            }
            link.stream = UnixStream::connect(socket)
                .and_then(|mut stream| stream.write_all(resume.as_bytes()).map(|()| stream))
                .ok();
            if link.stream.is_some() {
                break;
            }
            backoff = (backoff * 2).min(Duration::from_secs(4));
        }
    }
}

/// Reads the daemon's replies until it hangs up: None then, or the error it sent.
fn refusal(mut reader: UnixStream) -> Option<String> {
    let _ = reader.set_read_timeout(None);
    let mut input = Vec::new();
    let mut chunk = [0u8; 256];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => return None,
            Ok(n) => input.extend_from_slice(&chunk[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Err(_) => return None,
        }
        while let Some(line) = wire::take_line(&mut input) {
            if let Some(Reply::Error(why)) = Reply::parse(&line) {
                return Some(why);
            }
        }
        if input.len() > wire::MAX_LINE {
            input.clear();
        }
    }
}

/// Runs the command to its end and reports it to the daemon, if there is one on the line.
/// `request` is what was asked for the turn, sent again if the connection has to be remade.
fn run_command(
    command: &[OsString],
    stream: UnixStream,
    socket: &Path,
    request: &Message,
    reap_always: bool,
    run_timeout: Option<&RunTimeout>,
) -> i32 {
    let link = Arc::new(Mutex::new(Link {
        stream: Some(stream),
        ended: false,
    }));
    let client_pid = std::process::id() as i32;
    let admission = match jobs::probe(client_pid) {
        jobs::Probe::Found(client) => Some(Admission {
            pid: client_pid,
            start_us: client.start_us,
        }),
        _ => None,
    };
    let began = Instant::now();
    let (pid, started) = match spawn(command, admission) {
        Ok(spawned) => spawned,
        Err(NotRun { code, why }) => {
            say(&format!("{}: {why}", command[0].to_string_lossy()));
            tell(&link, Message::Done(code, None));
            return code;
        }
    };
    GROUP.store(pid, Ordering::SeqCst);
    // A signal that came in between the spawn and the line above.
    let early = PENDING.swap(0, Ordering::SeqCst);
    if early != 0 {
        // SAFETY: signalling the group this process just started.
        unsafe { libc::killpg(pid, early) };
        FORWARDED.store(true, Ordering::SeqCst);
    }
    tell(&link, Message::Started(pid));
    let resume = request.line() + &Message::Running(pid).line();
    let (watched, socket) = (Arc::clone(&link), socket.to_path_buf());
    // Without the thread a restart forgets the command, as it did before there was one. It
    // starts with the passed-on signals blocked, so they reach only the main thread, which
    // passes them on (see `reap`): never a thread that would signal a group left alone.
    let mask = hold_signals();
    let _ = std::thread::Builder::new()
        .name("membrake-link".into())
        .spawn(move || keep_link(&watched, &socket, &resume));
    restore_signals(&mask);
    let outcome = match run_timeout {
        Some(timeout) => wait_for_run(pid, started, timeout.duration),
        None => wait_for_exit(pid, false),
    };
    // The broker's elapsed measurement includes stopped time.
    let elapsed = began.elapsed();
    let timed_out = matches!(outcome, Ok(None));
    let exited = matches!(outcome, Ok(Some(false)));
    let held = match outcome {
        Ok(Some(signalled)) => reap(
            pid,
            reap_always || signalled || FORWARDED.load(Ordering::SeqCst),
            None,
        ),
        Ok(None) => reap(pid, true, run_timeout),
        // The group's number is no longer known to be held.
        Err(why) => {
            GROUP.store(0, Ordering::SeqCst);
            say(&format!("cannot wait for the command: {why}"));
            None
        }
    };
    const TIMED_OUT: i32 = 124;
    // If even SIGKILL could not stop the leader, a blocking release would hang past cleanup.
    if timed_out && !matches!(wait_for_exit(pid, true), Ok(Some(_))) {
        GROUP.store(0, Ordering::SeqCst);
        tell(&link, Message::Done(TIMED_OUT, None));
        return TIMED_OUT;
    }
    let (code, usage) = release(pid);
    let code = if timed_out { TIMED_OUT } else { code };
    if let Some(before) = held {
        restore_signals(&before);
    }
    let elapsed_ms = elapsed
        .as_nanos()
        .div_ceil(1_000_000)
        .clamp(1, u128::from(u64::MAX)) as u64;
    let stats = usage.as_ref().map(|usage| Completion {
        elapsed_ms,
        peak_bytes: usage.ru_maxrss.max(0) as u64,
        completed: exited && !FORWARDED.load(Ordering::SeqCst),
    });
    tell(&link, Message::Done(code, stats));
    if let Message::Request {
        class: RequestClass::Ci,
        ..
    } = request
        && let Some(usage) = usage
    {
        let seconds = |t: libc::timeval| t.tv_sec as f64 + f64::from(t.tv_usec) / 1_000_000.0;
        say(&format!(
            "real {:.3}s user {:.3}s sys {:.3}s",
            elapsed_ms as f64 / 1_000.0,
            seconds(usage.ru_utime),
            seconds(usage.ru_stime),
        ));
    }
    code
}

/// Runs `args.command`, queued for memory. Returns the exit code.
pub fn run(args: Args) -> i32 {
    let Args {
        label,
        class,
        socket,
        command,
        reap: reap_always,
        run_timeout,
    } = args;
    if let Some(hint) = watcher_hint(&command) {
        say(&format!("watch mode cannot be queued; {hint}"));
        return 2;
    }
    if std::env::var(ADMITTED)
        .ok()
        .as_deref()
        .and_then(Admission::parse)
        .is_some_and(|admission| admission.is_live())
    {
        // Replaces this process: the command is as direct as it can be.
        let error = Command::new(&command[0]).args(&command[1..]).exec();
        let not_run = NotRun::of(error.raw_os_error().unwrap_or(libc::ENOEXEC));
        say(&format!(
            "{}: {}",
            command[0].to_string_lossy(),
            not_run.why
        ));
        return not_run.code;
    }
    install_signal_handlers();
    let request = Message::Request {
        label: wire::sanitize(
            label
                .as_deref()
                .unwrap_or(&wire::command_signature(&command)),
            wire::MAX_LABEL,
        ),
        signature: wire::signature(&command, label.as_deref()),
        first_attempt_us: Some((crate::signals::wall() * 1e6) as u64),
        class,
    };
    let mut liveness = Liveness::new();
    let mut reported = String::new();
    let mut backoff = Duration::from_millis(50);
    let mut reconnect = None;
    let mut waited = Waited::new();
    loop {
        let turn = wait_for_turn(
            &socket,
            &request,
            &mut liveness,
            &mut reconnect,
            &mut waited,
        );
        let why = match turn {
            Ok(stream) => {
                if let Some(line) = waited.admitted_line() {
                    say(&line);
                }
                return run_command(
                    &command,
                    stream,
                    &socket,
                    &request,
                    reap_always,
                    run_timeout.as_ref(),
                );
            }
            Err(Stopped::Refused(why)) => {
                say(&why);
                return 1;
            }
            Err(Stopped::Unavailable(why)) => why,
            Err(Stopped::Disconnected(why)) => {
                reconnect = Some(Reconnect {
                    deadline: Instant::now() + RECONNECT_LIMIT,
                    backoff: Duration::from_millis(250),
                });
                why
            }
            Err(Stopped::Signalled(sig)) => return 128 + sig,
        };
        // Time without a daemon to give a reason is not charged to the last one it gave.
        waited.told(WaitReason::Unspecified, 0);
        if let Some(retry) = &reconnect {
            if Instant::now() >= retry.deadline {
                say(&format!("queue unavailable ({why}); command did not start"));
                return 1;
            }
        } else if let Some(failure) = liveness.failure(&socket, true) {
            let failure = liveness.describe(&socket, failure);
            say(&format!("queue unavailable ({why}); {failure}"));
            return 1;
        }
        if reported != why {
            reported = why;
            say(&format!("queue waiting ({reported}); retrying"));
        }
        if let Some(retry) = &mut reconnect {
            let until = retry.deadline.min(Instant::now() + retry.backoff);
            while PENDING.load(Ordering::SeqCst) == 0 {
                let remaining = until.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                std::thread::sleep(remaining.min(LOOK_UP));
            }
            retry.backoff = (retry.backoff * 2).min(Duration::from_secs(4));
        } else {
            std::thread::sleep(backoff);
            backoff = (backoff * 2).min(Duration::from_secs(1));
        }
    }
}

struct Liveness {
    latest: f64,
    next_check: f64,
    limit: f64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LivenessFailure {
    Offline,
    Stale,
}

impl Liveness {
    fn new() -> Self {
        let now = crate::signals::uptime();
        // Tests shorten the heartbeat limit with the existing liveness fixture knob.
        let limit = std::env::var("MEMBRAKE_TEST_RETRY_MS")
            .ok()
            .and_then(|ms| ms.parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .map_or(60.0, |ms| Duration::from_millis(ms).as_secs_f64());
        Self {
            latest: now,
            next_check: now,
            limit,
        }
    }

    fn failure(&mut self, socket: &Path, force: bool) -> Option<LivenessFailure> {
        let now = crate::signals::uptime();
        if !force && now < self.next_check {
            return None;
        }
        self.next_check = now + self.limit.min(1.0) / 2.0;
        if !crate::broker::daemon_alive(socket) {
            return Some(LivenessFailure::Offline);
        }
        self.latest = crate::broker::heartbeat(socket)
            .filter(|&stamp| stamp <= now)
            .unwrap_or(self.latest);
        (now - self.latest > self.limit).then_some(LivenessFailure::Stale)
    }

    fn describe(&self, socket: &Path, failure: LivenessFailure) -> String {
        match failure {
            LivenessFailure::Offline => format!(
                "no live daemon owns {}; command did not start",
                socket.display()
            ),
            LivenessFailure::Stale => format!(
                "daemon heartbeat is stale (over {} s); command did not start",
                self.limit
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::GIB;

    #[test]
    fn stopped_child_does_not_look_exited() {
        use crate::testutil::Sleeper;
        use std::process::Stdio;
        use std::sync::mpsc;

        let mut child = Sleeper(
            Command::new("/bin/cat")
                .stdin(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let pid = child.pid();
        // SAFETY: this test just spawned the child and still holds it.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
        assert!(child.settles(true));

        let (send, receive) = mpsc::channel();
        let observer = std::thread::spawn(move || {
            send.send(wait_for_exit(pid, false)).unwrap();
        });
        let during_stop = receive.recv_timeout(Duration::from_secs(12));
        let still_stopped = child.stopped();
        let polled_exit = wait_for_exit(pid, true);

        drop(child.0.stdin.take());
        // SAFETY: same child as above. Closing stdin lets it exit on resume.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
        assert_eq!(during_stop, Err(mpsc::RecvTimeoutError::Timeout));
        assert!(still_stopped);
        assert_eq!(polled_exit, Ok(None));
        assert_eq!(
            receive.recv_timeout(Duration::from_secs(5)),
            Ok(Ok(Some(false)))
        );
        observer.join().unwrap();
        assert!(child.0.wait().unwrap().success());
    }

    #[test]
    fn run_timeout_accepts_whole_seconds_minutes_and_hours() {
        for (text, seconds) in [("90", 90), ("90s", 90), ("15m", 900), ("1h", 3600)] {
            let timeout: RunTimeout = text.parse().unwrap();
            assert_eq!(timeout.duration, Duration::from_secs(seconds));
        }
    }

    #[test]
    fn queued_lines_explain_the_reason_and_preserve_old_daemon_text() {
        for (position, reason, expected) in [
            (
                1,
                WaitReason::Unspecified,
                "queued for memory (position 1, needs 1.0 GiB)",
            ),
            (1, WaitReason::Tight, "queued (position 1): memory is tight"),
            (
                1,
                WaitReason::Frozen,
                "queued (position 1): a job is frozen",
            ),
            (
                2,
                WaitReason::Measuring,
                "queued (position 2): first run of this command is still being measured",
            ),
            (
                2,
                WaitReason::Behind,
                "queued (position 2): behind another request, needs 1.0 GiB",
            ),
            (
                1,
                WaitReason::Cap {
                    used: 40 * GIB,
                    reserved: 8 * GIB,
                    cap: 48 * GIB,
                },
                "queued (position 1): insufficient room under the cap (40.0 GiB background + 8.0 GiB reserved of a 48.0 GiB cap), needs 1.0 GiB",
            ),
        ] {
            assert_eq!(queued_line(position, GIB, reason), expected);
        }
    }
}
