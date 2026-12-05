use clap::{Args, Parser, Subcommand};
use membrake::act;
use membrake::engine::Policy;
use membrake::exec;
use membrake::jobs::{self, Rules};
use membrake::recorder;
use membrake::runner::{self, Location, RunOptions};
use membrake::source::{Live, Scripted, refuse_root};
use membrake::wire::DEFAULT_SOCKET;
use std::ffi::OsString;
use std::fs::File;
use std::io::{BufReader, Write};
use std::path::PathBuf;
use std::process::ExitCode;

const GIB: f64 = (1u64 << 30) as f64;
const LOG_DIR: &str = "/var/log/membrake";
const DRY_RUN_LOG_DIR: &str = "/var/log/membrake/dry-run";

/// A memory brake and queue for macOS.
///
/// When many heavy jobs (type-checkers, test runners, builds) together outgrow physical
/// memory, macOS does not kill them: it compresses, swaps and finally freezes. `membrake
/// exec` queues a heavy command until there is memory for it. The daemon watches what the
/// kernel actually runs out of (compressor occupancy and room for swap), freezes (SIGSTOP)
/// eligible groups when measured pressure warrants it, resumes frozen jobs when it recovers,
/// and kills only at measured kill pressure.
///
/// A job is a process group. Never touched: application, XPC and extension bundles, system
/// processes, groups led by a uid below 500 or mixing users, the agent CLIs (claude, codex),
/// terminal multiplexers and terminals, and membrake's own group.
#[derive(Parser)]
#[command(name = "membrake", version, after_help = EXAMPLES)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

const EXAMPLES: &str = "\
Examples:
  membrake status                          live signals, frozen jobs, next candidates
  membrake run --dry-run                   log every decision, send no signals
  sudo membrake run --protect-user ci      what the LaunchDaemon runs
  membrake exec -- bun run test            start it when there is memory for it
  membrake replay /var/log/membrake/samples.tsv";

#[derive(Subcommand)]
enum Command {
    /// Watch memory and freeze, resume and kill jobs (what the LaunchDaemon runs)
    ///
    /// Samples once a second. Frozen jobs are recorded in the state directory first, and are
    /// resumed when membrake starts and when it receives SIGTERM, SIGINT or SIGHUP. Run as
    /// root to act on other users' jobs; only one instance may run at a time.
    ///
    /// Also serves the queue: `membrake exec` asks for its turn on the socket (--socket) and
    /// the daemon starts each command based on memory and running jobs' CPU commitments.
    Run(RunArgs),
    /// Show the live signals, the frozen jobs and the next candidates
    ///
    /// Needs no privileges; it lists what the calling user can see.
    Status(StatusArgs),
    /// Feed a recorded samples.tsv through the engine and print what it would do
    ///
    /// Nothing is signalled. The candidate jobs are the ones recorded in the file.
    Replay(ReplayArgs),
    /// Queue a command for memory and CPU admission
    ///
    /// Asks the daemon (`membrake run`) for a turn, waits for the go-ahead, runs the command
    /// at the caller's priority in a process group of its own, and exits
    /// with its exit code (128 plus the signal if it died of one). The daemon starts a command
    /// when its expected memory fits and running jobs commit less than the CPU budget.
    /// Below the freeze tier, tight memory allows the first job to start and lets jobs
    /// smaller than the freeze minimum use spare capacity. Frozen jobs stop admissions.
    /// If the queue is unavailable the client exits with an error. A queued client whose
    /// connection drops has up to 30 s to rejoin before it exits with an error. A running
    /// command keeps its turn across a daemon restart: its client tells the new daemon. A nested
    /// call runs directly while the `membrake exec` that admitted it is still running.
    /// Otherwise, it queues.
    Exec(ExecArgs),
}

/// Policy knobs shared by every command.
#[derive(Args)]
struct PolicyArgs {
    /// Never freeze a job smaller than this
    #[arg(long, value_name = "GB", default_value_t = 1.0)]
    min_job_gb: f64,
    /// Minimum time between freezes, between resumes, and after a kill
    #[arg(long, value_name = "SECONDS", default_value_t = 10.0)]
    settle_seconds: f64,
    /// Time a frozen job can wait before sustained freeze pressure allows an overdue kill of an
    /// unqueued job, or resumes an admitted one
    #[arg(long, value_name = "MINUTES", default_value_t = 15.0)]
    max_freeze_minutes: f64,
}

/// Which groups are eligible, and in what order.
#[derive(Args)]
struct RuleArgs {
    /// Exempt this user's jobs from freezing and killing (repeatable). A uid below 500
    /// also needs --include-user to be considered for group classification.
    #[arg(long, value_name = "NAME")]
    protect_user: Vec<String>,
    /// Treat this user's jobs as eligible even though its uid is below 500 (repeatable)
    #[arg(long, value_name = "NAME")]
    include_user: Vec<String>,
    /// Prefer jobs matching this POSIX extended regex when victim class and excess are tied; matched
    /// against process names, executable paths and the leader's command line (repeatable)
    #[arg(long, value_name = "REGEX")]
    prefer: Vec<String>,
    /// Jobs matching this regex are never touched. Added to the built-in list, which always
    /// protects claude, codex, Claude Code's install directory, tmux, herdr and common
    /// terminals (repeatable)
    #[arg(long, value_name = "REGEX")]
    never: Vec<String>,
}

#[derive(Args)]
struct RunArgs {
    #[command(flatten)]
    policy: PolicyArgs,
    #[command(flatten)]
    rules: RuleArgs,
    /// Log every decision but send no signals, run no hooks and touch no state; logs go to
    /// the `dry-run` subdirectory of the default log directory so they never mix with the
    /// live daemon's
    #[arg(long)]
    dry_run: bool,
    /// Seconds between SIGTERM and SIGKILL when a kill is not an emergency
    #[arg(long, value_name = "SECONDS", default_value_t = 5.0)]
    term_seconds: f64,
    /// Percentage of logical CPU cores subtracted from the soft admission budget
    #[arg(
        long,
        value_name = "PERCENT",
        value_parser = clap::value_parser!(u32).range(0..100),
        default_value_t = membrake::queue::DEFAULT_CPU_HEADROOM_PERCENT
    )]
    cpu_headroom_percent: u32,
    /// Where frozen jobs are recorded so a restart can resume them
    #[arg(long, value_name = "DIR", default_value = "/var/db/membrake")]
    state_dir: PathBuf,
    /// Where samples.tsv and events.log are written [default: /var/log/membrake, or
    /// /var/log/membrake/dry-run with --dry-run]
    #[arg(long, value_name = "DIR")]
    log_dir: Option<PathBuf>,
    /// Run `/bin/sh -c CMD` on every freeze, resume and kill, with MEMBRAKE_EVENT,
    /// MEMBRAKE_PGID, MEMBRAKE_BYTES, MEMBRAKE_COMMAND and MEMBRAKE_UID set
    #[arg(long, value_name = "CMD")]
    on_event: Option<String>,
    /// Where `membrake exec` asks for its turn; any local user may [default:
    /// /var/run/membrake.sock]
    // The default is applied in `execute`, not here: a simulated run has none, so that it can
    // never reach for the live daemon's socket.
    #[arg(long, value_name = "PATH")]
    socket: Option<PathBuf>,
    /// TEST ONLY, hidden from `--help`. Take the readings from this file (the samples.tsv
    /// format, one row per tick; see `source::Scripted`) instead of the kernel. The process
    /// table is still scanned and real groups are still signalled, so it also needs
    /// `--simulate-only`, explicit `--state-dir` and `--log-dir` (never the live daemon's
    /// defaults), and refuses to run as root, before it does anything else. It signals
    /// only groups whose leader is a child of the process that started it.
    #[arg(
        long,
        value_name = "FILE",
        hide = true,
        conflicts_with = "dry_run",
        requires_all = ["simulate_only", "state_dir", "log_dir"]
    )]
    simulate: Option<PathBuf>,
    /// TEST ONLY, hidden. With `--simulate`: of the groups led by a child of the process that
    /// started the daemon, only those whose leader's command line matches this regex are
    /// eligible, so simulated readings reach the processes a test spawned and no others.
    #[arg(long, value_name = "REGEX", hide = true, requires = "simulate")]
    simulate_only: Option<String>,
}

#[derive(Args)]
struct ExecArgs {
    /// What the queue shows for this command [default: the command and its first two plain
    /// arguments]
    #[arg(long, value_name = "LABEL")]
    label: Option<String>,
    /// Put waiting CI jobs ahead of other waiting jobs (accepted value: ci)
    #[arg(long, value_name = "CLASS")]
    class: Option<membrake::queue::RequestClass>,
    /// The daemon's socket
    #[arg(long, value_name = "PATH", default_value = DEFAULT_SOCKET)]
    socket: PathBuf,
    /// When the command ends, stop what it left running in its process group (SIGTERM, then
    /// SIGKILL after 10 s). Without it, that happens only when the command was interrupted;
    /// otherwise one line says what is left. Applies when this call starts a process group of
    /// its own.
    #[arg(long)]
    reap: bool,
    /// Limit run time after launch (seconds, or a number with s, m or h), pausing while the
    /// command is stopped and stopping its process group with status 124 if it is still
    /// running at the deadline check. An exit observed at that check keeps its status
    /// (checks are up to 50 ms apart), and a nested call sharing its caller's group ignores
    /// the limit.
    #[arg(long, value_name = "DURATION", allow_hyphen_values = true)]
    run_timeout: Option<exec::RunTimeout>,
    /// The command and its arguments, after `--`
    #[arg(last = true, required = true, value_name = "COMMAND")]
    command: Vec<OsString>,
}

#[derive(Args)]
struct StatusArgs {
    #[command(flatten)]
    policy: PolicyArgs,
    #[command(flatten)]
    rules: RuleArgs,
    /// Where frozen jobs are recorded
    #[arg(long, value_name = "DIR", default_value = "/var/db/membrake")]
    state_dir: PathBuf,
}

#[derive(Args)]
struct ReplayArgs {
    #[command(flatten)]
    policy: PolicyArgs,
    /// A samples.tsv written by `membrake run`
    file: PathBuf,
}

fn policy(args: &PolicyArgs) -> Result<Policy, String> {
    for (name, value, min) in [
        ("--min-job-gb", args.min_job_gb, 0.0),
        ("--settle-seconds", args.settle_seconds, 0.0),
        ("--max-freeze-minutes", args.max_freeze_minutes, 0.0),
    ] {
        if !value.is_finite() || value < min {
            return Err(format!("{name} must be a non-negative number"));
        }
    }
    Ok(Policy {
        min_job_bytes: (args.min_job_gb * GIB) as u64,
        settle: args.settle_seconds,
        max_freeze: args.max_freeze_minutes * 60.0,
        ..Policy::default()
    })
}

fn rules(args: &RuleArgs) -> Result<Rules, String> {
    let uids = |names: &[String]| {
        names
            .iter()
            .map(|n| jobs::uid_of(n))
            .collect::<Result<Vec<_>, _>>()
    };
    Rules::new(
        &args.never,
        &args.prefer,
        uids(&args.protect_user)?,
        uids(&args.include_user)?,
        runner::own_pgid(),
    )
}

/// `membrake run`. A simulated run (test only) is refused to root before anything else:
/// before the state directory is opened, a lock taken or a recorded job continued, all of
/// which `runner::run` does first.
fn run(a: RunArgs, uid: u32, euid: u32) -> Result<(), String> {
    let RunArgs {
        policy: policy_args,
        rules: rule_args,
        dry_run,
        term_seconds,
        cpu_headroom_percent,
        state_dir,
        log_dir,
        on_event,
        socket,
        simulate,
        simulate_only,
    } = a;
    // A simulated run signals real groups on scripted readings. It may reach only the
    // children of the process that started it, the test that spawned both them and it; this
    // is read from the kernel here, once, and applies to everything signalled, recovery of
    // the jobs a previous run froze included. A parent that is launchd means the test has
    // gone: whatever is orphaned would be fair game.
    let parent = match &simulate {
        Some(_) => {
            refuse_root(uid, euid)?;
            let parent = i32::try_from(std::os::unix::process::parent_id()).unwrap_or(0);
            if parent <= 1 {
                return Err("--simulate needs the test that started it as its parent".into());
            }
            act::confine_to_children_of(parent);
            parent
        }
        None => 0,
    };
    // Only where the files are is needed to recover the jobs a previous run froze, so
    // that comes first. The rest is checked after the recovery: a flag that no longer
    // parses, or an account that has been deleted since the daemon was configured,
    // must not leave work frozen.
    let location = Location {
        state_dir,
        log_dir: log_dir
            .unwrap_or_else(|| PathBuf::from(if dry_run { DRY_RUN_LOG_DIR } else { LOG_DIR })),
        dry_run,
        // A simulated run never reaches for the live daemon's socket.
        socket: socket.or_else(|| simulate.is_none().then(|| PathBuf::from(DEFAULT_SOCKET))),
    };
    let configure = move || -> Result<RunOptions, String> {
        if !term_seconds.is_finite() || term_seconds < 0.0 {
            return Err("--term-seconds must be a non-negative number".into());
        }
        let mut rules = rules(&rule_args)?;
        if let Some(only) = &simulate_only {
            rules = rules.only_matching(only, parent)?;
        }
        Ok(RunOptions {
            policy: policy(&policy_args)?,
            rules,
            term_seconds,
            cpu_headroom_percent,
            on_event,
        })
    };
    match simulate {
        Some(script) => runner::run(location, move || {
            Ok((configure()?, Scripted::open(&script)?))
        }),
        None => runner::run(location, move || Ok((configure()?, Live::new()))),
    }
}

fn execute(cli: Cli) -> Result<ExitCode, String> {
    // SAFETY: getuid and geteuid have no preconditions.
    let (uid, euid) = unsafe { (libc::getuid(), libc::geteuid()) };
    execute_as(cli, uid, euid)
}

/// `execute` for a process with these real and effective user ids.
fn execute_as(cli: Cli, uid: u32, euid: u32) -> Result<ExitCode, String> {
    let done: Result<(), String> = match cli.command {
        Command::Run(a) => run(a, uid, euid),
        Command::Status(a) => runner::status(&policy(&a.policy)?, &rules(&a.rules)?, &a.state_dir),
        Command::Replay(a) => {
            let file = File::open(&a.file).map_err(|e| format!("{}: {e}", a.file.display()))?;
            use std::io::IsTerminal;
            let color = std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none();
            recorder::replay_with(
                BufReader::new(file),
                policy(&a.policy)?,
                &mut std::io::stdout(),
                color,
            )
            .map(|_| ())
            .map_err(|e| format!("{}: {e}", a.file.display()))
        }
        Command::Exec(a) => {
            return Ok(ExitCode::from(exec::run(exec::Args {
                label: a.label,
                class: a.class.unwrap_or_default(),
                socket: a.socket,
                command: a.command,
                reap: a.reap,
                run_timeout: a.run_timeout,
            }) as u8));
        }
    };
    done.map(|()| ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    match execute(Cli::parse()) {
        Ok(code) => code,
        Err(e) => {
            // Not eprintln!: it panics when stderr is closed.
            let _ = writeln!(std::io::stderr(), "membrake: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use membrake::act::{self, State};
    use std::os::unix::process::CommandExt;
    use std::process::Command as Process;
    use std::time::{Duration, Instant};

    #[test]
    fn exec_rejects_unknown_queue_classes_and_names_ci() {
        for value in ["default", "interactive", "CI"] {
            let Err(error) =
                Cli::try_parse_from(["membrake", "exec", "--class", value, "--", "true"])
            else {
                panic!("accepted {value:?}");
            };
            assert_eq!(error.exit_code(), 2);
            assert!(error.to_string().contains("expected ci"), "{error}");
        }
    }

    /// A simulated run is refused to root before anything else happens. `runner::run` opens
    /// the state directory, takes the lock and continues the jobs a previous run froze,
    /// all of which the refusal in `Scripted::open` comes too late to stop: a `--simulate`
    /// run as root would have sent SIGCONT to whatever was recorded, and only then said no.
    /// Here the ids are root's by argument (a test never runs as root) and the state
    /// directory holds a stopped, recorded job: after the refusal it is still stopped and
    /// still recorded, and no file or directory the run would have made exists.
    #[test]
    fn a_simulated_run_as_root_is_refused_before_the_state_directory_is_touched() {
        let dir =
            std::env::temp_dir().join(format!("membrake-test-{}-main-root", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (state, log, socket) = (dir.join("state"), dir.join("log"), dir.join("q.sock"));

        let mut sleeper = Process::new("sleep")
            .arg("300")
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = sleeper.id() as i32;
        let leader = membrake::jobs::bsd_info(pid).unwrap();
        let job = membrake::jobs::Job {
            pgid: pid,
            leader_pid: pid,
            start_us: leader.start_us,
            uid: leader.uid,
            bytes: 1 << 30,
            procs: 1,
            prefer: false,
            protected: false,
            stopped: false,
            command: "sleep 300".into(),
        };
        let mut recorded = State::open(&state).unwrap();
        act::freeze(&mut recorded, &job, membrake::signals::wall(), &mut || None).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !membrake::jobs::bsd_info(pid).is_some_and(|p| p.stopped) {
            assert!(Instant::now() < deadline, "the job was never stopped");
            std::thread::sleep(Duration::from_millis(10));
        }
        let held = std::fs::read_to_string(state.join("frozen.tsv")).unwrap();

        let cli = Cli::try_parse_from([
            OsString::from("membrake"),
            "run".into(),
            "--min-job-gb".into(),
            "0".into(),
            "--simulate".into(),
            "/nonexistent/script.tsv".into(),
            "--simulate-only".into(),
            "^sleep 300$".into(),
            "--state-dir".into(),
            state.clone().into(),
            "--log-dir".into(),
            log.clone().into(),
            "--socket".into(),
            socket.clone().into(),
        ])
        .unwrap();
        let refused = match execute_as(cli, 0, 0) {
            Err(e) => e,
            Ok(code) => panic!("a simulated run as root went ahead: {code:?}"),
        };
        assert!(refused.contains("refuses to run as root"), "{refused}");
        // The effective id alone is enough, as for a set-uid copy.
        let again = Cli::try_parse_from([
            OsString::from("membrake"),
            "run".into(),
            "--simulate".into(),
            "/nonexistent/script.tsv".into(),
            "--simulate-only".into(),
            "x".into(),
            "--state-dir".into(),
            state.clone().into(),
            "--log-dir".into(),
            log.clone().into(),
        ])
        .unwrap();
        assert!(execute_as(again, 501, 0).is_err());

        assert!(
            membrake::jobs::bsd_info(pid).is_some_and(|p| p.stopped),
            "the recorded job was not continued"
        );
        assert_eq!(
            std::fs::read_to_string(state.join("frozen.tsv")).unwrap(),
            held,
            "and its record was not touched"
        );
        assert!(!state.join("membrake.lock").exists(), "no lock was taken");
        assert!(
            !log.exists() && !socket.exists(),
            "and nothing else was made"
        );
        let _ = sleeper.kill();
        let _ = sleeper.wait();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
