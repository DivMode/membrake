//! The flight recorder: samples, optional queue traces and a human-readable event log, each
//! size-capped with one rotated generation. `replay` reads the samples back through the engine.
//!
//! Nothing here can stop the brake: every write is best effort, and a file that cannot be
//! opened or reopened is retried on the next write. The sampling thread does no file work
//! at all. Events, samples and queue traces go to separate threads, each over a
//! bounded queue; when it is full (the disk is stuck, a terminal is not being read) the event
//! or sample is dropped and counted, and the count is written when the thread catches up. The
//! threads are separate so that a file that blocks holds up only itself, and each does its
//! own fsyncs. A gap in the samples means membrake itself was not running, or that the disk
//! was too far behind to take them.

use crate::engine::{Action, Engine, Policy, Step};
use crate::jobs::{Job, one_line};
use crate::queue::{Reservation, ReservationLimit, Scheduler};
use crate::signals::{self, Pressure, Signals, VmMemory};
use crate::spool::Spool;
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, IsTerminal, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

pub const SAMPLES_FILE: &str = "samples.tsv";
const QUEUE_TRACE_FILE: &str = "queue-trace.tsv";
const QUEUE_TRACE_HEADER: &str = "time\tuptime\tbackground\tcap\trunning\n";
pub const EVENTS_FILE: &str = "events.log";
const SAMPLES_CAP: u64 = 32 << 20;
const EVENTS_CAP: u64 = 8 << 20;
const SYNC_EVERY: Duration = Duration::from_secs(10);
/// A problem with either TSV file is said on stderr at most this often per file.
const WARN_EVERY: Duration = Duration::from_secs(60);
/// Events that may wait for the logger thread. Past this they are dropped. A burst of
/// thousands of simultaneous launches is a queue note each, all forwarded in one tick (#31).
const EVENT_QUEUE: usize = 16_384;
/// Row buffers per TSV writer. At one a second, a disk that stalls for four minutes costs
/// no sample. Past this a sample is dropped.
const SAMPLE_QUEUE: usize = 256;

/// `time` is the wall clock (for people); `uptime` is the engine's clock, which `replay`
/// uses. The next seven columns are the raw readings `replay` feeds the engine.
/// `occupancy` and `tight` are derived. The historical ETA column is left empty.
///
/// `jobs` is the candidate list the engine was shown on that sample. Empty means the process
/// table was not scanned; `-` means it was scanned and nothing qualified. Otherwise entries
/// `pgid:leader_pid:start_us:uid:bytes:procs:flags:command` joined by `;`, with flags among
/// `p` (preferred), `P` (protected user), `s` (stopped) or `-`.
/// `reservations` records the admitted group identities and limits used to rank victims.
/// The six trailing VM columns (`wired`, `internal`, `external`, `comp_occ`, `comp_uncomp`,
/// `comp_swapped`) record `host_statistics64` counters when available (empty otherwise) so
/// offline replay and queue calibration can run on the VM basis.
pub const HEADER: &str = "time\tuptime\tsegments\tpages\tswap_used\theadroom\tram\tlevel\tpressure\toccupancy\teta_s\ttight\tjobs\treservations\twired\tinternal\texternal\tcomp_occ\tcomp_uncomp\tcomp_swapped\n";

/// An append-only file that moves itself to `<name>.1` when the next write would pass the
/// cap. It opens lazily and re-opens after any failure, so a full disk or a missing
/// directory costs log lines, never the daemon.
struct Log {
    path: PathBuf,
    file: Option<File>,
    written: u64,
    cap: u64,
    header: &'static str,
}

impl Log {
    fn new(path: PathBuf, cap: u64, header: &'static str) -> Log {
        Log {
            path,
            file: None,
            written: 0,
            cap,
            header,
        }
    }

    /// Opens the file (and its directory) if it is not open, and makes it well formed: a
    /// header on an empty file, a newline after a torn last line.
    fn ensure_open(&mut self) -> io::Result<()> {
        if self.file.is_some() {
            return Ok(());
        }
        if let Some(dir) = self.path.parent() {
            fs::create_dir_all(dir)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let len = file.metadata()?.len();
        let mut written = len;
        if len == 0 {
            file.write_all(self.header.as_bytes())?;
            written += self.header.len() as u64;
        } else if !ends_with_newline(&self.path, len)? {
            file.write_all(b"\n")?;
            written += 1;
        }
        self.file = Some(file);
        self.written = written;
        Ok(())
    }

    fn rotate(&mut self) -> io::Result<()> {
        let mut old = self.path.clone().into_os_string();
        old.push(".1");
        fs::rename(&self.path, old)?;
        // If the new file cannot be created `file` stays None and the next write retries.
        self.file = None;
        self.ensure_open()
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.ensure_open()?;
        if self.written + bytes.len() as u64 > self.cap && self.written > self.header.len() as u64 {
            self.rotate()?;
        }
        let Some(file) = self.file.as_mut() else {
            return Err(io::Error::other("log file is not open"));
        };
        if let Err(e) = file.write_all(bytes) {
            // Possibly a partial line: reopen next time, which also restores the newline.
            self.file = None;
            return Err(e);
        }
        self.written += bytes.len() as u64;
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        self.file.as_ref().map_or(Ok(()), File::sync_data)
    }
}

fn ends_with_newline(path: &Path, len: u64) -> io::Result<bool> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(len - 1))?;
    let mut last = [0u8; 1];
    file.read_exact(&mut last)?;
    Ok(last[0] == b'\n')
}

/// What the sampling thread says to the logger thread.
enum Message {
    /// One finished line of the event log.
    Event(String),
    /// Answer once everything sent before this has been written and synced.
    Flush(mpsc::Sender<()>),
}

/// The thread that writes the event log (and mirrors it to a terminal), and its queue.
struct Logger {
    queue: SyncSender<Message>,
    /// Events dropped because the queue was full, not yet reported.
    dropped: Arc<AtomicU64>,
}

impl Logger {
    fn spawn(events: Log, mirror: bool) -> io::Result<Logger> {
        let (queue, inbox) = mpsc::sync_channel(EVENT_QUEUE);
        let dropped = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&dropped);
        thread::Builder::new()
            .name("membrake-log".into())
            .spawn(move || log_events(&inbox, events, &counter, mirror))?;
        Ok(Logger { queue, dropped })
    }
}

/// One line to the event log, and to stdout if that is a terminal. Errors are ignored: logging
/// must never stop the brake.
fn write_line(events: &mut Log, mirror: bool, line: &str) {
    if mirror {
        // Not print!: that panics when stdout is closed.
        let _ = io::stdout().write_all(line.as_bytes());
        let _ = io::stdout().flush();
    }
    let _ = events.append(line.as_bytes());
}

/// An event as a finished line of the event log.
fn event_line(wall: f64, kind: &str, text: &str) -> String {
    let mut line = String::new();
    timestamp(&mut line, wall);
    let _ = writeln!(line, " {kind} {}", one_line(text, 1000));
    line
}

/// The queue is empty: say how many events were dropped while it was full, and make what has
/// been written durable.
fn idle(events: &mut Log, dropped: &AtomicU64, mirror: bool, unsynced: &mut bool) {
    let lost = dropped.swap(0, Ordering::Relaxed);
    if lost > 0 {
        let line = event_line(
            signals::wall(),
            "warn",
            &format!("{lost} log event(s) were dropped while the log was not keeping up"),
        );
        write_line(events, mirror, &line);
        *unsynced = true;
    }
    if *unsynced {
        *unsynced = false;
        let _ = events.sync();
    }
}

fn log_events(inbox: &Receiver<Message>, mut events: Log, dropped: &AtomicU64, mirror: bool) {
    let mut unsynced = false;
    loop {
        let message = match inbox.try_recv() {
            Ok(message) => message,
            Err(TryRecvError::Disconnected) => break,
            Err(TryRecvError::Empty) => {
                idle(&mut events, dropped, mirror, &mut unsynced);
                match inbox.recv_timeout(Duration::from_secs(1)) {
                    Ok(message) => message,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }
        };
        match message {
            Message::Event(line) => {
                write_line(&mut events, mirror, &line);
                unsynced = true;
            }
            Message::Flush(done) => {
                idle(&mut events, dropped, mirror, &mut unsynced);
                let _ = done.send(());
            }
        }
    }
    idle(&mut events, dropped, mirror, &mut unsynced);
}

/// What the sampling thread says to either TSV writer.
enum SampleMsg<T> {
    /// One row. The buffer goes back to the sampling thread once it is written.
    Line(T),
    /// Make what has been written durable, around the events queued so far.
    Sync,
    /// Answer once everything sent before this has been written and synced.
    Flush(mpsc::Sender<()>),
}

/// Each TSV has its own spool and pool of reusable rows so a stalled trace can never
/// cost a sample. The sampling thread keeps one row until the writer accepts it.
struct Rows<T> {
    spool: Spool<SampleMsg<T>>,
    free: Receiver<T>,
    spare: Option<T>,
}

impl<T: Send + 'static> Rows<T> {
    fn record(&mut self, fill: impl FnOnce(&mut T)) {
        let Some(mut row) = self.spare.take().or_else(|| self.free.try_recv().ok()) else {
            return self.spool.count_dropped();
        };
        fill(&mut row);
        if let Err(SampleMsg::Line(row)) = self.spool.offer(SampleMsg::Line(row)) {
            self.spare = Some(row);
        }
    }

    fn flush(&self, done: mpsc::Sender<()>, deadline: Instant) -> Sent {
        send_by(|m| self.spool.try_send(m), SampleMsg::Flush(done), deadline)
    }
}

fn spawn_rows<T: Send + 'static>(
    name: &'static str,
    what: &'static str,
    dropped: &'static str,
    mut log: Log,
    events: Option<SyncSender<Message>>,
    new_row: impl Fn() -> T,
    mut append: impl FnMut(&mut Log, &T) -> io::Result<()> + Send + 'static,
) -> io::Result<Rows<T>> {
    let (give_back, free) = mpsc::sync_channel(SAMPLE_QUEUE + 1);
    for _ in 1..SAMPLE_QUEUE {
        let _ = give_back.try_send(new_row());
    }
    let (mut last_sync, mut last_warned) = (Instant::now(), None::<Instant>);
    let spool = Spool::spawn(
        name,
        SAMPLE_QUEUE,
        move |row| match row {
            SampleMsg::Line(row) => {
                if let Err(e) = append(&mut log, &row)
                    && last_warned.is_none_or(|at| at.elapsed() >= WARN_EVERY)
                {
                    last_warned = Some(Instant::now());
                    // Not eprintln!: that panics when stderr is closed.
                    let _ = writeln!(io::stderr(), "membrake: cannot record the {what}: {e}");
                }
                let _ = give_back.try_send(row);
                if last_sync.elapsed() >= SYNC_EVERY {
                    last_sync = Instant::now();
                    let _ = log.sync();
                }
            }
            SampleMsg::Sync => {
                let _ = log.sync();
            }
            SampleMsg::Flush(done) => {
                let _ = log.sync();
                let _ = done.send(());
            }
        },
        move |lost| {
            if let Some(events) = &events {
                let text = format!("{lost} {dropped}");
                let _ = events.try_send(Message::Event(event_line(signals::wall(), "warn", &text)));
            }
        },
    )?;
    Ok(Rows {
        spool,
        free,
        spare: Some(new_row()),
    })
}

/// Only numbers cross to the writer. Neither labels nor process identities are needed.
/// `id` keeps concurrent requests from one session apart.
struct TraceJob {
    id: u64,
    session: i32,
    need: u64,
    footprint: u64,
    charge: u64,
}

#[derive(Default)]
struct TraceRow {
    wall: f64,
    time: f64,
    background: u64,
    cap: u64,
    running: Vec<TraceJob>,
}

impl TraceRow {
    fn format(&self, line: &mut String) {
        line.clear();
        let _ = write!(
            line,
            "{:.3}\t{:.3}\t{}\t{}\t",
            self.wall, self.time, self.background, self.cap
        );
        for (i, job) in self.running.iter().enumerate() {
            if i > 0 {
                line.push(';');
            }
            let _ = write!(
                line,
                "{}:{}:{}:{}:{}",
                job.id, job.session, job.need, job.footprint, job.charge
            );
        }
        line.push('\n');
    }
}

pub struct Recorder {
    dir: PathBuf,
    /// None if the thread could not be started: samples are then lost.
    samples: Option<Rows<String>>,
    trace: Option<Rows<TraceRow>>,
    /// None if the thread could not be started: events are then lost.
    logger: Option<Logger>,
    /// Events have been queued since the last `sync_events`.
    dirty: bool,
}

/// How a message fared on its way into a queue.
enum Sent {
    Queued,
    /// The thread has ended: there is nothing to wait for.
    Gone,
    /// There was no room before the deadline.
    Full,
}

/// Puts `message` into a queue, waiting for room until `deadline`.
fn send_by<T>(
    mut try_send: impl FnMut(T) -> Result<(), TrySendError<T>>,
    mut message: T,
    deadline: Instant,
) -> Sent {
    loop {
        match try_send(message) {
            Ok(()) => return Sent::Queued,
            Err(TrySendError::Full(m)) => message = m,
            Err(TrySendError::Disconnected(_)) => return Sent::Gone,
        }
        if Instant::now() >= deadline {
            return Sent::Full;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

impl Recorder {
    /// Never fails: the files open on first use, on the threads that write them (see
    /// `ensure_open` to learn of a problem with the directory).
    pub fn new(dir: &Path) -> Recorder {
        Recorder::for_run(dir, false)
    }

    pub(crate) fn for_run(dir: &Path, queue_trace: bool) -> Recorder {
        let mut rec = Recorder::with_caps(dir, SAMPLES_CAP, EVENTS_CAP);
        if queue_trace && let Err(e) = rec.enable_queue_trace() {
            rec.event(
                signals::wall(),
                "warn",
                &format!("cannot start the queue trace writer: {e}"),
            );
        }
        rec
    }

    /// `new`, then check the directory now so a problem is reported at start-up.
    pub fn open(dir: &Path) -> io::Result<Recorder> {
        let mut rec = Recorder::new(dir);
        rec.ensure_open()?;
        Ok(rec)
    }

    fn with_caps(dir: &Path, samples_cap: u64, events_cap: u64) -> Recorder {
        // Events go to stdout only on a terminal. Under launchd stdout is a file that
        // newsyslog cannot rotate while launchd holds it open, and the event log has them all.
        let mirror = io::stdout().is_terminal();
        let logger = Logger::spawn(Log::new(dir.join(EVENTS_FILE), events_cap, ""), mirror).ok();
        let samples = spawn_rows(
            "membrake-samples",
            "sample",
            "sample(s) were dropped while the samples file was not keeping up",
            Log::new(dir.join(SAMPLES_FILE), samples_cap, HEADER),
            logger.as_ref().map(|l| l.queue.clone()),
            || String::with_capacity(1024),
            |log, line| log.append(line.as_bytes()),
        )
        .ok();
        Recorder {
            dir: dir.to_path_buf(),
            samples,
            trace: None,
            logger,
            dirty: false,
        }
    }

    /// Checks that the directory exists, or can be made. (The files themselves are opened by
    /// the threads that write them: opening one can block.)
    pub fn ensure_open(&mut self) -> io::Result<()> {
        fs::create_dir_all(&self.dir)
    }

    fn enable_queue_trace(&mut self) -> io::Result<()> {
        let mut line = String::new();
        let rows = spawn_rows(
            "membrake-queue-trace",
            "queue trace",
            "queue trace row(s) were dropped while the trace file was not keeping up",
            Log::new(
                self.dir.join(QUEUE_TRACE_FILE),
                SAMPLES_CAP,
                QUEUE_TRACE_HEADER,
            ),
            self.logger.as_ref().map(|l| l.queue.clone()),
            || TraceRow {
                running: Vec::with_capacity(16),
                ..TraceRow::default()
            },
            move |log, row| {
                row.format(&mut line);
                log.append(line.as_bytes())
            },
        )?;
        self.trace = Some(rows);
        Ok(())
    }

    /// Called with the scheduler locked. Take only the active tick's numbers, without
    /// formatting, waiting for a buffer or doing any file work.
    pub(crate) fn queue_sample(&mut self, s: &Signals, sched: &Scheduler) {
        let Some(trace) = &mut self.trace else { return };
        if sched.running().is_empty() && sched.waiting().is_empty() {
            return;
        }
        trace.record(|row| {
            row.wall = s.wall;
            row.time = sched.sample_time();
            row.background = sched.used();
            row.cap = sched.cap().unwrap_or(0);
            row.running.clear();
            row.running
                .extend(sched.running().iter().map(|job| TraceJob {
                    id: job.id,
                    session: job.session,
                    need: job.need,
                    footprint: job.latest_footprint().unwrap_or(0),
                    charge: job.reservation(row.time),
                }));
        });
    }

    /// Hands one sample to the thread that writes the samples file. `jobs` is the candidate
    /// list the engine was shown, if it asked for one (`Some(&[])` records a scan that found
    /// nothing). Never waits, and allocation-free once the row buffers have grown to fit: if
    /// the thread has fallen `SAMPLE_QUEUE` samples behind, this one is dropped and counted.
    pub fn sample(&mut self, s: &Signals, step: &Step, jobs: Option<&[Job]>) {
        self.sample_with_admissions(s, step, jobs, &[]);
    }

    pub(crate) fn sample_with_admissions(
        &mut self,
        s: &Signals,
        step: &Step,
        jobs: Option<&[Job]>,
        reservations: &[Reservation],
    ) {
        if let Some(samples) = &mut self.samples {
            samples.record(|line| format_row_with_admissions(line, s, step, jobs, reservations));
        }
    }

    fn sync_samples(&self) {
        if let Some(samples) = &self.samples {
            let _ = samples.spool.try_send(SampleMsg::Sync);
        }
    }

    /// Queues one event for the event log (and the terminal, if stdout is one). Never waits:
    /// if the logger thread has fallen `EVENT_QUEUE` events behind, this one is dropped and
    /// counted.
    pub fn event(&mut self, wall: f64, kind: &str, text: &str) {
        let Some(logger) = &self.logger else {
            return;
        };
        match logger
            .queue
            .try_send(Message::Event(event_line(wall, kind, text)))
        {
            Ok(()) => self.dirty = true,
            Err(TrySendError::Full(_)) => {
                logger.dropped.fetch_add(1, Ordering::Relaxed);
            }
            Err(TrySendError::Disconnected(_)) => {}
        }
    }

    /// Asks the samples thread to make the samples around any events queued since the last
    /// call durable. Never waits.
    pub fn sync_events(&mut self) {
        if self.dirty {
            self.dirty = false;
            self.sync_samples();
        }
    }

    /// Waits up to `timeout` for all threads to write and sync everything queued so far.
    /// False if they had not by then (a disk or terminal is stuck). For shutdown and tests;
    /// the sampling loop never calls this.
    pub fn flush(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (done, answer) = mpsc::channel();
        let mut waiting = 0;
        if let Some(logger) = &self.logger {
            match send_by(
                |m| logger.queue.try_send(m),
                Message::Flush(done.clone()),
                deadline,
            ) {
                Sent::Queued => waiting += 1,
                Sent::Gone => {}
                Sent::Full => return false,
            }
        }
        if let Some(samples) = &self.samples {
            match samples.flush(done.clone(), deadline) {
                Sent::Queued => waiting += 1,
                Sent::Gone => {}
                Sent::Full => return false,
            }
        }
        if let Some(trace) = &self.trace {
            match trace.flush(done.clone(), deadline) {
                Sent::Queued => waiting += 1,
                Sent::Gone => {}
                Sent::Full => return false,
            }
        }
        drop(done);
        (0..waiting).all(|_| {
            answer
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .is_ok()
        })
    }
}

/// One TSV line (with its newline) in `line`, which is cleared first. Allocation-free once
/// the buffer has grown to fit.
pub fn format_row(line: &mut String, s: &Signals, step: &Step, jobs: Option<&[Job]>) {
    format_row_with_admissions(line, s, step, jobs, &[]);
}

fn format_row_with_admissions(
    line: &mut String,
    s: &Signals,
    step: &Step,
    jobs: Option<&[Job]>,
    reservations: &[Reservation],
) {
    line.clear();
    let _ = write!(
        line,
        "{:.3}\t{:.3}\t{:.4}\t{:.4}\t{}\t{}\t{}\t{}\t{}\t{:.4}\t",
        s.wall,
        s.time,
        s.segments,
        s.pages,
        s.swap_used,
        s.headroom,
        s.ram,
        s.level,
        s.pressure as u8,
        step.occupancy
    );
    let _ = write!(line, "\t{}\t", u8::from(step.tight));
    match jobs {
        None => {}
        Some([]) => line.push('-'),
        Some(jobs) => {
            for (i, j) in jobs.iter().enumerate() {
                if i > 0 {
                    line.push(';');
                }
                let _ = write!(
                    line,
                    "{}:{}:{}:{}:{}:{}:",
                    j.pgid, j.leader_pid, j.start_us, j.uid, j.bytes, j.procs
                );
                for (set, flag) in [(j.prefer, 'p'), (j.protected, 'P'), (j.stopped, 's')] {
                    if set {
                        line.push(flag);
                    }
                }
                if line.ends_with(':') {
                    line.push('-');
                }
                line.push(':');
                line.extend(
                    j.command
                        .chars()
                        .map(|c| if c == ';' || c.is_control() { ' ' } else { c }),
                );
            }
        }
    }
    line.push('\t');
    for (i, r) in reservations.iter().enumerate() {
        if i > 0 {
            line.push(';');
        }
        let _ = match r.limit {
            ReservationLimit::Learned(need) => write!(line, "{}:{}:l{need}", r.pgid, r.start_us),
            ReservationLimit::Cold(need) => write!(line, "{}:{}:c{need}", r.pgid, r.start_us),
        };
    }
    match s.vm {
        Some(vm) => {
            let _ = write!(
                line,
                "\t{}\t{}\t{}\t{}\t{}\t{}",
                vm.wired, vm.internal, vm.external, vm.comp_occ, vm.comp_uncomp, vm.comp_swapped,
            );
        }
        None => line.push_str("\t\t\t\t\t\t"),
    }
    line.push('\n');
}

/// `2026-11-05T16:20:01Z`
pub fn timestamp(out: &mut String, time: f64) {
    let secs = time.floor() as libc::time_t;
    // SAFETY: gmtime_r writes into the zeroed tm we pass.
    let tm = unsafe {
        let mut tm: libc::tm = std::mem::zeroed();
        libc::gmtime_r(&secs, &mut tm);
        tm
    };
    let _ = write!(
        out,
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec
    );
}

pub fn job_text(job: &Job) -> String {
    format!(
        "{:.1}GB group {} ({} procs, uid {}): {}",
        job.bytes as f64 / (1u64 << 30) as f64,
        job.pgid,
        job.procs,
        job.uid,
        job.command
    )
}

/// An action as an event kind and line of text; the runner and `replay` print the same words.
pub fn describe(action: &Action) -> (&'static str, String) {
    match action {
        Action::Stall { gap } => (
            "stall",
            format!("{gap:.1}s since the previous sample; the fill rate was reset"),
        ),
        Action::Warn { text } => ("warn", text.clone()),
        Action::Freeze { job, reason } => ("freeze", format!("{} [{reason}]", job_text(job))),
        Action::Resume { job } => ("resume", job_text(job)),
        Action::Kill {
            job,
            immediate,
            reason,
            ..
        } => (
            "kill",
            format!(
                "{} [{reason}{}]",
                job_text(job),
                if *immediate { "; immediate" } else { "" }
            ),
        ),
    }
}

// ---------------------------------------------------------------------------------------
// Reading it back

pub struct Row {
    pub signals: Signals,
    /// None: the process table was not scanned on this sample.
    pub jobs: Option<Vec<Job>>,
    reservations: Vec<Reservation>,
}

fn parse_job(entry: &str) -> Option<Job> {
    let mut f = entry.splitn(8, ':');
    let (pgid, leader_pid, start_us, uid, bytes, procs, flags) = (
        f.next()?.parse().ok()?,
        f.next()?.parse().ok()?,
        f.next()?.parse().ok()?,
        f.next()?.parse().ok()?,
        f.next()?.parse().ok()?,
        f.next()?.parse().ok()?,
        f.next()?,
    );
    Some(Job {
        pgid,
        leader_pid,
        start_us,
        uid,
        bytes,
        procs,
        prefer: flags.contains('p'),
        protected: flags.contains('P'),
        stopped: flags.contains('s'),
        command: f.next()?.to_string(),
    })
}

fn parse_reservation(entry: &str) -> Option<Reservation> {
    let mut fields = entry.split(':');
    let (pgid, start_us, need) = (fields.next()?, fields.next()?, fields.next()?);
    (fields.next().is_none()).then_some(Reservation {
        pgid: pgid.parse().ok()?,
        start_us: start_us.parse().ok()?,
        limit: if let Some(learned) = need.strip_prefix('l') {
            ReservationLimit::Learned(learned.parse().ok()?)
        } else if let Some(cold) = need.strip_prefix('c') {
            ReservationLimit::Cold(cold.parse().ok()?)
        } else if need == "0" {
            // Older recordings used zero for a cold job and did not save its default.
            ReservationLimit::Cold(0)
        } else {
            ReservationLimit::Learned(need.parse().ok()?)
        },
    })
}

pub fn parse_row(line: &str) -> Result<Row, String> {
    let f: Vec<&str> = line.split('\t').collect();
    if !matches!(f.len(), 13..=16 | 20) {
        return Err(format!(
            "expected 13 to 16 or 20 tab-separated columns, found {}",
            f.len()
        ));
    }
    let num = |i: usize| -> Result<f64, String> {
        f[i].parse()
            .map_err(|_| format!("column {} is not a number: {:?}", i + 1, f[i]))
    };
    let int = |i: usize| -> Result<u64, String> {
        f[i].parse()
            .map_err(|_| format!("column {} is not an integer: {:?}", i + 1, f[i]))
    };
    let jobs = match f[12] {
        "" => None,
        "-" => Some(Vec::new()),
        list => Some(
            list.split(';')
                .map(|e| parse_job(e).ok_or_else(|| format!("bad job entry {e:?}")))
                .collect::<Result<_, _>>()?,
        ),
    };
    let vm = if f.len() == 20 && !f[14..20].iter().all(|col| col.is_empty()) {
        Some(VmMemory {
            wired: int(14)?,
            internal: int(15)?,
            external: int(16)?,
            comp_occ: int(17)?,
            comp_uncomp: int(18)?,
            comp_swapped: int(19)?,
        })
    } else {
        None
    };
    Ok(Row {
        signals: Signals {
            wall: num(0)?,
            time: num(1)?,
            segments: num(2)?,
            pages: num(3)?,
            swap_used: int(4)?,
            headroom: int(5)?,
            ram: int(6)?,
            level: i32::try_from(int(7)?).map_err(|_| "level out of range".to_string())?,
            pressure: Pressure::from_raw(int(8)?),
            vm,
        },
        jobs,
        reservations: match f.len() {
            14 | 20 => f.get(13),
            16 => f.get(15),
            _ => None,
        }
        .into_iter()
        .flat_map(|entries| entries.split(';'))
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            parse_reservation(entry).ok_or_else(|| format!("bad reservation entry {entry:?}"))
        })
        .collect::<Result<_, _>>()?,
    })
}

/// First field of the line that stands for a tick whose signals could not be read, in a
/// script for `run --simulate`: `unreadable<TAB>UPTIME`. Never written by the recorder.
pub const UNREADABLE: &str = "unreadable";

/// One line of a script for `run --simulate` (test only).
pub enum ScriptedRow {
    Signals(Signals),
    Unreadable { time: f64 },
}

/// A samples.tsv row, or the `unreadable` marker line. The jobs column of a row is ignored.
pub fn parse_scripted(line: &str) -> Result<ScriptedRow, String> {
    let Some(rest) = line
        .strip_prefix(UNREADABLE)
        .and_then(|r| r.strip_prefix('\t'))
    else {
        return parse_row(line).map(|row| ScriptedRow::Signals(row.signals));
    };
    match rest.parse::<f64>() {
        Ok(time) if time.is_finite() => Ok(ScriptedRow::Unreadable { time }),
        _ => Err(format!("{UNREADABLE} needs an uptime, found {rest:?}")),
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub samples: u64,
    pub freezes: u64,
    pub resumes: u64,
    pub kills: u64,
    pub stalls: u64,
}

/// Feeds a recorded TSV through a fresh engine and prints what it would do. The candidate
/// list is the last one recorded (a scan that found nothing clears it), less jobs the replay
/// has killed; nothing is signalled. A torn final line, as left by a crash, is skipped with
/// a warning; a malformed complete line is an error.
pub fn replay(input: impl BufRead, policy: Policy, out: &mut impl Write) -> io::Result<Summary> {
    replay_with(input, policy, out, false)
}

/// The colour of an event kind on a terminal: freeze blue, resume green, kill red.
fn paint(kind: &str) -> &'static str {
    match kind {
        "freeze" => "\x1b[1;34m",
        "resume" => "\x1b[1;32m",
        "kill" => "\x1b[1;31m",
        _ => "\x1b[33m",
    }
}

/// `replay`, optionally colouring each event kind (for a terminal).
pub fn replay_with(
    mut input: impl BufRead,
    policy: Policy,
    out: &mut impl Write,
    color: bool,
) -> io::Result<Summary> {
    let mut engine = Engine::new(policy);
    let mut summary = Summary::default();
    let mut jobs: Vec<Job> = Vec::new();
    let mut reservations = Vec::new();
    let mut killed: Vec<(i32, u64)> = Vec::new();
    let mut raw = Vec::new();
    let mut n = 0;
    loop {
        raw.clear();
        if input.read_until(b'\n', &mut raw)? == 0 {
            break;
        }
        n += 1;
        let complete = raw.ends_with(b"\n");
        let text = String::from_utf8_lossy(&raw);
        let line = text.trim_end_matches(['\n', '\r']);
        if line.is_empty() || line.starts_with("time\t") {
            continue;
        }
        let row = match parse_row(line) {
            Ok(row) => row,
            Err(e) if !complete => {
                writeln!(out, "warn: line {n} is a torn final line, skipped ({e})")?;
                break;
            }
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("line {n}: {e}"),
                ));
            }
        };
        if let Some(mut list) = row.jobs {
            // A recording made without these kills (or a synthetic one) still lists the
            // jobs; a killed job is gone, so it must not be chosen again.
            list.retain(|j| {
                !killed
                    .iter()
                    .any(|&(pgid, start)| j.pgid == pgid && j.start_us == start)
            });
            jobs = list;
            reservations = row.reservations;
        }
        summary.samples += 1;
        let step = engine.step_with_admissions(&row.signals, &reservations, || jobs.clone());
        for action in &step.actions {
            match action {
                Action::Stall { .. } => summary.stalls += 1,
                Action::Freeze { .. } => summary.freezes += 1,
                Action::Resume { .. } => summary.resumes += 1,
                Action::Kill { job, .. } => {
                    summary.kills += 1;
                    killed.push((job.pgid, job.start_us));
                    jobs.retain(|j| j.pgid != job.pgid);
                }
                Action::Warn { .. } => {}
            }
            let (kind, text) = describe(action);
            let mut ts = String::new();
            timestamp(&mut ts, row.signals.wall);
            if color {
                writeln!(
                    out,
                    "\x1b[2m{ts}\x1b[0m {}{kind}\x1b[0m {text}",
                    paint(kind)
                )?;
            } else {
                writeln!(out, "{ts} {kind} {text}")?;
            }
        }
    }
    writeln!(
        out,
        "replayed {} samples: {} freezes, {} resumes, {} kills, {} stalls",
        summary.samples, summary.freezes, summary.resumes, summary.kills, summary.stalls
    )?;
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::mkfifo;

    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("membrake-test-{}-rec-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// Sample `i`: engine time 5000+i, wall clock 1_700_000_000+i.
    fn signals(i: u32, occupancy: f64, level: i32) -> Signals {
        Signals {
            time: 5000.0 + f64::from(i),
            wall: 1_700_000_000.0 + f64::from(i),
            segments: occupancy,
            pages: 0.125,
            swap_used: 3 << 30,
            headroom: 500 << 30,
            ram: 96 << 30,
            level,
            pressure: Pressure::Normal,
            vm: None,
        }
    }

    fn job(pgid: i32, start_us: u64, gb: u64, flags: (bool, bool, bool), command: &str) -> Job {
        Job {
            pgid,
            leader_pid: pgid,
            start_us,
            uid: 501,
            bytes: gb << 30,
            procs: 3,
            prefer: flags.0,
            protected: flags.1,
            stopped: flags.2,
            command: command.into(),
        }
    }

    fn jobs3() -> [Job; 3] {
        [
            job(10, 1_000, 8, (false, false, false), "tsc --build"),
            job(
                11,
                2_000,
                4,
                (true, false, false),
                "vitest run; --reporter dot",
            ),
            job(12, 3_000, 6, (false, true, true), "node ci.js"),
        ]
    }

    /// What the recorder writes is exactly what replay reads, and replay then makes the
    /// engine's decision on it: the preferred job is frozen. Both clocks survive.
    #[test]
    fn recorded_samples_replay_through_the_engine() {
        let dir = scratch("roundtrip");
        let mut rec = Recorder::open(&dir).unwrap();
        let jobs = jobs3();
        let mut engine = Engine::new(Policy::default());
        let mut written = Vec::new();
        for i in 0..4 {
            let s = signals(i, 0.65, 35);
            let step = engine.step(&s, || jobs.to_vec());
            rec.sample(&s, &step, (i == 1).then_some(&jobs[..]));
            written.push(s);
        }
        assert!(
            rec.flush(Duration::from_secs(5)),
            "the sample thread answers"
        );
        let text = fs::read_to_string(dir.join(SAMPLES_FILE)).unwrap();
        assert!(text.starts_with(HEADER));
        let rows: Vec<Row> = text
            .lines()
            .skip(1)
            .map(|l| parse_row(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 4);
        for (row, s) in rows.iter().zip(&written) {
            assert_eq!(row.signals, *s);
        }
        let listed = rows[1].jobs.as_ref().unwrap();
        assert_eq!(listed.len(), 3);
        assert_eq!(
            listed[1].command, "vitest run  --reporter dot",
            "';' is not allowed in a command"
        );
        assert_eq!(
            (listed[1].prefer, listed[2].protected, listed[2].stopped),
            (true, true, true)
        );
        assert_eq!(listed[0].bytes, 8 << 30);
        assert!(rows[0].jobs.is_none(), "not scanned");

        let mut out = Vec::new();
        let summary = replay(text.as_bytes(), Policy::default(), &mut out).unwrap();
        // The engine saw the jobs only on the second sample, so that is where it can pick
        // one: the largest group ranks first.
        assert_eq!(summary.samples, 4);
        let printed = String::from_utf8(out).unwrap();
        assert!(printed.contains("freeze 8.0GB group 10"), "{printed}");
        assert!(printed.contains("2023-11-14T22:13:2"), "{printed}");
    }

    /// "Scanned and found nothing" is not "not scanned": replay must drop the old candidates
    /// on the first and keep them on the second.
    #[test]
    fn an_empty_scan_is_recorded_differently_from_no_scan() {
        let jobs = jobs3();
        // Candidates at sample 0, then sample 1 either found none or did not scan, then a
        // crunch at samples 2-3 (two strikes freeze).
        let tsv = |at_one: Option<&[Job]>| {
            let mut tsv = String::from(HEADER);
            let mut line = String::new();
            let samples = [
                (0, 0.10, 80, Some(&jobs[..])),
                (1, 0.10, 80, at_one),
                (2, 0.65, 35, None),
                (3, 0.65, 35, None),
            ];
            for (i, occ, level, list) in samples {
                let s = signals(i, occ, level);
                let step = Engine::new(Policy::default()).step(&s, Vec::new);
                format_row(&mut line, &s, &step, list);
                tsv.push_str(&line);
            }
            tsv
        };
        let rows: Vec<Row> = tsv(Some(&[]))
            .lines()
            .skip(1)
            .map(|l| parse_row(l).unwrap())
            .collect();
        assert_eq!(rows[1].jobs.as_deref(), Some(&[][..]));
        assert!(rows[2].jobs.is_none());

        let replayed = |text: String| {
            let mut out = Vec::new();
            let summary = replay(text.as_bytes(), Policy::default(), &mut out).unwrap();
            (summary, String::from_utf8(out).unwrap())
        };
        let (kept, _) = replayed(tsv(None));
        assert_eq!(
            kept.freezes, 1,
            "not scanned: the carried candidates are still there"
        );
        let (cleared, printed) = replayed(tsv(Some(&[])));
        assert_eq!(cleared.freezes, 0, "{printed}");
        assert!(printed.contains("no eligible job"), "{printed}");
    }

    #[test]
    fn replay_uses_the_same_reservations_to_choose_a_victim() {
        let jobs = jobs3();
        let reservations = [
            Reservation {
                pgid: jobs[0].pgid,
                start_us: jobs[0].start_us,
                limit: ReservationLimit::Learned(4 << 30),
            },
            Reservation {
                pgid: jobs[1].pgid,
                start_us: jobs[1].start_us,
                limit: ReservationLimit::Cold(8 << 30),
            },
        ];
        let mut tsv = String::from(HEADER);
        let mut line = String::new();
        let mut engine = Engine::new(Policy::default());
        for i in 0..2 {
            let s = signals(i, 0.65, 35);
            let step = engine.step_with_admissions(&s, &reservations, || jobs.to_vec());
            format_row_with_admissions(&mut line, &s, &step, Some(&jobs), &reservations);
            tsv.push_str(&line);
        }
        let mut out = Vec::new();
        replay(tsv.as_bytes(), Policy::default(), &mut out).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("freeze 8.0GB group 10"), "{out}");
        assert!(!out.contains("freeze 4.0GB group 11"), "{out}");
    }

    /// A split admission can leave a group a learned limit of zero; replay must not read it
    /// as an older recording's cold zero.
    #[test]
    fn a_learned_zero_limit_round_trips_and_a_legacy_zero_stays_cold() {
        let jobs = jobs3();
        let reservations = [Reservation {
            pgid: jobs[0].pgid,
            start_us: jobs[0].start_us,
            limit: ReservationLimit::Learned(0),
        }];
        let s = signals(0, 0.65, 35);
        let step = Engine::new(Policy::default())
            .step_with_admissions(&s, &reservations, || jobs.to_vec());
        let mut line = String::new();
        format_row_with_admissions(&mut line, &s, &step, Some(&jobs), &reservations);
        let row = parse_row(line.trim_end()).unwrap();
        assert!(
            matches!(row.reservations.as_slice(), [r] if matches!(r.limit, ReservationLimit::Learned(0))),
            "{line}"
        );
        assert!(matches!(
            parse_reservation("10:5:0").unwrap().limit,
            ReservationLimit::Cold(0)
        ));
    }

    #[test]
    fn replay_carries_reservations_until_the_next_job_scan() {
        let jobs = [job(10, 1_000, 8, (false, false, false), "tsc --build")];
        let reservations = [Reservation {
            pgid: jobs[0].pgid,
            start_us: jobs[0].start_us,
            limit: ReservationLimit::Learned(4 << 30),
        }];
        for (rescan, expected_kills) in [(false, 0), (true, 1)] {
            let mut tsv = String::from(HEADER);
            let mut line = String::new();
            for i in 0..12 {
                let s = signals(i, 0.86, 35);
                let step = Engine::new(Policy::default()).step(&s, Vec::new);
                let list = (i == 0 || rescan && i == 1).then_some(&jobs[..]);
                let recorded_reservations = if i == 0 { &reservations[..] } else { &[] };
                format_row_with_admissions(&mut line, &s, &step, list, recorded_reservations);
                tsv.push_str(&line);
            }
            let mut out = Vec::new();
            let summary = replay(tsv.as_bytes(), Policy::default(), &mut out).unwrap();
            let printed = String::from_utf8(out).unwrap();
            assert_eq!(summary.freezes, 1, "{printed}");
            assert_eq!(summary.kills, expected_kills, "{printed}");
        }
    }

    #[test]
    fn legacy_growth_columns_do_not_change_measured_pressure_decisions() {
        let jobs = jobs3();
        let mut replays = Vec::new();
        for credited in [false, true] {
            let mut tsv = String::new();
            let mut line = String::new();
            let mut engine = Engine::new(Policy::default());
            for i in 0..=13 {
                let occupancy = match i {
                    0..=10 => 0.40 + 0.018 * f64::from(i),
                    11..=12 => 0.65,
                    _ => 0.93,
                };
                let mut s = signals(i, occupancy, 43 - 8 * i.min(10) as i32 / 10);
                s.pressure = Pressure::Warn;
                let step = engine.step(&s, Vec::new);
                format_row(&mut line, &s, &step, Some(&jobs));
                for field in line.split('\t').take(13) {
                    tsv.push_str(field);
                    tsv.push('\t');
                }
                let growth = if credited {
                    (8u64 << 30) * u64::from(i.min(10)) / 10
                } else {
                    0
                };
                use std::fmt::Write as _;
                writeln!(tsv, "{growth}\t0\t").unwrap();
            }
            let mut out = Vec::new();
            let summary = replay(tsv.as_bytes(), Policy::default(), &mut out).unwrap();
            assert_eq!(
                (summary.freezes, summary.kills),
                (1, 1),
                "{}",
                String::from_utf8_lossy(&out)
            );
            replays.push(out);
        }
        assert_eq!(replays[0], replays[1]);
    }

    #[test]
    fn replay_rejects_a_malformed_line() {
        let text = format!("{HEADER}1\t2\t3\n");
        let err = replay(text.as_bytes(), Policy::default(), &mut Vec::new()).unwrap_err();
        assert!(err.to_string().contains("line 2"), "{err}");
    }

    /// A crash can leave half a line at the end. Replay keeps everything before it.
    #[test]
    fn replay_skips_a_torn_final_line_with_a_warning() {
        let dir = scratch("torn");
        let mut rec = Recorder::open(&dir).unwrap();
        let mut engine = Engine::new(Policy::default());
        for i in 0..3 {
            let s = signals(i, 0.10, 80);
            let step = engine.step(&s, Vec::new);
            rec.sample(&s, &step, None);
        }
        assert!(
            rec.flush(Duration::from_secs(5)),
            "the sample thread answers"
        );
        let mut text = fs::read_to_string(dir.join(SAMPLES_FILE)).unwrap();
        text.push_str("1700000003.000\t5003.000\t0.10"); // cut off mid-line, no newline
        let mut out = Vec::new();
        let summary = replay(text.as_bytes(), Policy::default(), &mut out).unwrap();
        assert_eq!(summary.samples, 3);
        assert!(
            String::from_utf8(out).unwrap().contains("torn final line"),
            "a warning names the skipped line"
        );
    }

    /// The log never grows past its cap: the full file moves to `.1` and a fresh one starts
    /// with the header again.
    #[test]
    fn logs_rotate_at_their_cap() {
        let dir = scratch("rotate");
        let mut rec = Recorder::with_caps(&dir, 400, 400);
        let mut engine = Engine::new(Policy::default());
        for i in 0..20 {
            let s = signals(i, 0.1, 80);
            let step = engine.step(&s, Vec::new);
            rec.sample(&s, &step, None);
            // One at a time: a burst would be dropped, as it should be, when the thread
            // is behind, and this is about what is written.
            assert!(rec.flush(Duration::from_secs(5)));
        }
        let main = fs::read_to_string(dir.join(SAMPLES_FILE)).unwrap();
        let old = fs::read_to_string(dir.join(format!("{SAMPLES_FILE}.1"))).unwrap();
        assert!(main.starts_with(HEADER) && old.starts_with(HEADER));
        assert!(
            main.len() <= 400 && old.len() <= 400,
            "{} {}",
            main.len(),
            old.len()
        );
        assert!(main.lines().count() > 1);
    }

    /// A file left with half a line gets its newline before anything is appended, so the
    /// torn line cannot swallow the next row.
    #[test]
    fn reopening_a_torn_log_starts_on_a_new_line() {
        let dir = scratch("newline");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(EVENTS_FILE),
            "2026-01-01T00:00:00Z start ok\n2026-01-01T00:00:01Z fre",
        )
        .unwrap();
        let mut rec = Recorder::open(&dir).unwrap();
        rec.event(1_700_000_000.0, "warn", "after the crash");
        assert!(rec.flush(Duration::from_secs(5)));
        let text = fs::read_to_string(dir.join(EVENTS_FILE)).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "{text}");
        assert_eq!(lines[1], "2026-01-01T00:00:01Z fre");
        assert!(lines[2].ends_with("warn after the crash"));
    }

    /// If the file cannot be opened (here: a directory stands in its place) writes fail but
    /// the log recovers by itself once the obstacle is gone, instead of failing forever.
    #[test]
    fn a_log_that_cannot_open_retries_on_the_next_write() {
        let dir = scratch("retry");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(EVENTS_FILE);
        fs::create_dir(&path).unwrap();
        let mut log = Log::new(path.clone(), 1 << 20, "");
        assert!(log.append(b"lost\n").is_err());
        assert!(log.append(b"lost again\n").is_err());
        fs::remove_dir(&path).unwrap();
        log.append(b"kept\n").unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "kept\n");
    }

    /// The event log is written by a thread of its own, so a log that stops accepting writes
    /// (here the file is a named pipe nobody reads) never makes the caller wait. Events are
    /// queued up to a limit and dropped past it; when the log works again the count of what
    /// was dropped is written, so what was written and what was reported add up to what was
    /// said.
    #[test]
    fn a_stuck_event_log_never_blocks_the_caller_and_the_drops_are_reported() {
        let dir = scratch("stuck");
        fs::create_dir_all(&dir).unwrap();
        let log = dir.join(EVENTS_FILE);
        mkfifo(&log);
        let mut rec = Recorder::new(&dir);

        let sent = EVENT_QUEUE + 1000;
        let started = Instant::now();
        for i in 0..sent {
            rec.event(1_700_000_000.0, "warn", &format!("event {i}"));
        }
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{sent} events took {:?} with nobody reading the log",
            started.elapsed()
        );

        // Space returns: a reader appears. It reads until the writer closes the pipe.
        let reader = thread::spawn(move || fs::read_to_string(log).unwrap());
        assert!(rec.flush(Duration::from_secs(10)), "the logger catches up");
        drop(rec);
        let text = reader.join().unwrap();

        let written = text.lines().filter(|l| l.contains(" warn event ")).count();
        let reported: usize = text
            .lines()
            .filter(|l| l.contains("were dropped"))
            .map(|l| {
                let (_, rest) = l.split_once(" warn ").unwrap();
                rest.split(' ').next().unwrap().parse::<usize>().unwrap()
            })
            .sum();
        assert!(
            reported > 0,
            "events were dropped and the drop was reported"
        );
        assert!(
            written >= EVENT_QUEUE - 1,
            "the queue's worth was kept: {written}"
        );
        assert_eq!(
            written + reported,
            sent,
            "{written} written, {reported} dropped"
        );
    }

    /// A burst of 2,200 launch notes reaches the event log whole even while the log is not
    /// being written (#31).
    #[test]
    fn a_burst_of_events_is_kept_while_the_log_is_stuck() {
        let dir = scratch("burst");
        fs::create_dir_all(&dir).unwrap();
        let log = dir.join(EVENTS_FILE);
        mkfifo(&log);
        let mut rec = Recorder::new(&dir);
        for i in 0..2_200 {
            rec.event(
                1_700_000_000.0,
                "queue",
                &format!("burst-{i} asks for a turn"),
            );
        }
        let reader = thread::spawn(move || fs::read_to_string(log).unwrap());
        assert!(rec.flush(Duration::from_secs(10)), "the logger catches up");
        drop(rec);
        let text = reader.join().unwrap();
        assert!(!text.contains("were dropped"), "nothing dropped");
        assert_eq!(
            text.lines()
                .filter(|l| l.contains(" asks for a turn"))
                .count(),
            2_200
        );
    }

    /// The samples file is written by a thread of its own, so one that stops accepting
    /// writes (here a named pipe nobody reads) never makes the caller wait, nor holds up the
    /// event log. Samples are queued up to a limit and dropped past it; the count is said in
    /// the event log, and what was written and what was dropped add up to what was recorded.
    #[test]
    fn a_stuck_samples_file_never_blocks_the_caller_and_the_drops_are_reported() {
        let dir = scratch("stuck-samples");
        fs::create_dir_all(&dir).unwrap();
        let samples = dir.join(SAMPLES_FILE);
        mkfifo(&samples);
        let mut rec = Recorder::new(&dir);
        let mut engine = Engine::new(Policy::default());

        let started = Instant::now();
        for i in 0..1000 {
            let s = signals(i, 0.1, 80);
            let step = engine.step(&s, Vec::new);
            rec.sample(&s, &step, None);
        }
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "1000 samples took {:?} with nobody reading the file",
            started.elapsed()
        );
        // The event log is a file of its own: it works while the samples file does not.
        rec.event(1_700_000_000.0, "warn", "still logging");
        let events = dir.join(EVENTS_FILE);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !fs::read_to_string(&events).is_ok_and(|t| t.contains("still logging")) {
            assert!(Instant::now() < deadline, "the event log was held up");
            thread::sleep(Duration::from_millis(10));
        }

        // Space returns: a reader appears. It reads until the writer closes the pipe.
        let reader = thread::spawn(move || fs::read_to_string(samples).unwrap());
        assert!(rec.flush(Duration::from_secs(10)), "the thread catches up");
        let written = {
            let mut text = String::new();
            // The writer holds the pipe open until the recorder is dropped.
            drop(rec);
            text.push_str(&reader.join().unwrap());
            text
        };
        let rows = written.lines().filter(|l| !l.starts_with("time\t")).count();
        // The samples thread reports its drops once its queue runs empty, after the flush
        // answered; the logger thread writes that report a moment later.
        let deadline = Instant::now() + Duration::from_secs(10);
        let said = loop {
            let said = fs::read_to_string(&events).unwrap();
            if said.contains("sample(s) were dropped") || Instant::now() >= deadline {
                break said;
            }
            thread::sleep(Duration::from_millis(10));
        };
        let reported: usize = said
            .lines()
            .filter(|l| l.contains("sample(s) were dropped"))
            .map(|l| {
                let (_, rest) = l.split_once(" warn ").unwrap();
                rest.split(' ').next().unwrap().parse::<usize>().unwrap()
            })
            .sum();
        assert!(reported > 0, "samples were dropped and the drop was said");
        assert!(
            rows >= SAMPLE_QUEUE - 1,
            "the queue's worth was kept: {rows}"
        );
        assert_eq!(rows + reported, 1000, "{rows} written, {reported} dropped");
    }

    /// A rotation that fails (here the `.1` name is taken by a directory) loses lines but
    /// does not wedge the log: the next write rotates and carries on.
    #[test]
    fn a_failed_rotation_is_retried_on_the_next_write() {
        let dir = scratch("rotate-retry");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(EVENTS_FILE);
        let old = dir.join(format!("{EVENTS_FILE}.1"));
        let mut log = Log::new(path.clone(), 30, "");
        log.append(b"0123456789012345678901234\n").unwrap();
        fs::create_dir(&old).unwrap();
        assert!(log.append(b"next line\n").is_err());
        fs::remove_dir(&old).unwrap();
        log.append(b"next line\n").unwrap();
        assert_eq!(
            fs::read_to_string(&old).unwrap(),
            "0123456789012345678901234\n"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "next line\n");
    }

    #[test]
    fn vm_counters_round_trip_and_legacy_fourteen_column_rows_still_parse() {
        let vm = VmMemory {
            wired: 6 << 30,
            internal: 42 << 30,
            external: 18 << 30,
            comp_occ: 10 << 30,
            comp_uncomp: 20 << 30,
            comp_swapped: 2 << 30,
        };
        let mut s = signals(0, 0.25, 72);
        s.vm = Some(vm);
        let reservations = [Reservation {
            pgid: 42,
            start_us: 9_000,
            limit: ReservationLimit::Learned(8 << 30),
        }];
        let step = Engine::new(Policy::default()).step(&s, Vec::new);
        let mut line = String::new();
        format_row_with_admissions(&mut line, &s, &step, None, &reservations);

        let parsed = parse_row(line.trim_end()).unwrap();
        assert_eq!(parsed.signals, s);
        assert_eq!(parsed.signals.vm, Some(vm));
        assert_eq!(parsed.reservations.len(), 1);
        assert_eq!(parsed.reservations[0].pgid, 42);

        // A scripted row preserves the recorded VM counters too.
        let ScriptedRow::Signals(scripted) = parse_scripted(line.trim_end()).unwrap() else {
            panic!("expected scripted signals");
        };
        assert_eq!(scripted.vm, Some(vm));

        // Legacy 14-column rows without VM counters continue to parse with `vm: None`.
        let legacy_14: String = line
            .trim_end()
            .split('\t')
            .take(14)
            .collect::<Vec<_>>()
            .join("\t");
        let parsed_legacy = parse_row(&legacy_14).unwrap();
        assert_eq!(parsed_legacy.signals.vm, None);
        assert_eq!(parsed_legacy.reservations.len(), 1);
        assert_eq!(parsed_legacy.reservations[0].pgid, 42);

        // Partial VM columns are rejected as malformed rather than silently dropped.
        let partial = format!("{legacy_14}\t100\t200\t\t\t\t");
        assert!(parse_row(&partial).is_err());
    }
}
