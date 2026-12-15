//! Memory admission from measured background use and whole-job reservations.
//! Requests behind the head can backfill within the current cap. Once the head has waited
//! one minute, backfills must preserve its chance to start while memory is calm.

use std::collections::VecDeque;
use std::num::NonZeroU64;

use crate::engine::Policy;
use crate::signals::VmMemory;
use crate::sizes::Demand;

/// Memory is counted in bytes; this is the unit of the defaults.
pub const GIB: u64 = 1 << 30;
/// XNU desktop `vm_pageout` protects `10 / 27` (~37%) of available non-compressed memory
/// for clean file cache (`vm_page_filecache_min_divisor = 27`), leaving `17 / 27` for
/// uncompressed anonymous pages before the kernel starts compressing them.
const FILE_CACHE_MIN_NUM: u128 = 10;
const FILE_CACHE_MIN_DEN: u128 = 27;
/// Minimum compressed RAM occupied before using the live compression ratio instead of the default.
const MIN_COMP_SAMPLE: u64 = GIB;
/// Conservative fallback compression ratio when the compressor holds less than `MIN_COMP_SAMPLE`.
const DEFAULT_COMP_RATIO: f64 = 1.5;
/// Upper bound on compression credit so highly compressible outliers cannot inflate the ceiling.
const MAX_COMP_RATIO: f64 = 2.0;
/// Memory in use is averaged over this long when deciding whether a command fits (seconds).
pub const USED_WINDOW: f64 = 5.0;
/// The cap is learned from the memory in use averaged over this long (seconds).
pub const CAP_WINDOW: f64 = 15.0;
/// The cap is probed upwards after this long without pressure (seconds).
pub const PROBE_AFTER: f64 = 60.0;
/// Each probe raises the cap by this percentage of RAM.
const PROBE_PERCENT: u64 = 5;
/// Readings kept: more than `CAP_WINDOW` holds at one a second.
const HISTORY: usize = 64;
const FRESH_SAMPLE_SECONDS: f64 = 2.5;
const EXCLUSIVE_WAIT_SECONDS: f64 = 600.0;
const HEAD_PRIORITY_WAIT_SECONDS: f64 = 60.0;
const STALL_WAIT_SECONDS: f64 = 10.0 * 60.0;
const COLD_PLATEAU_SECONDS: f64 = 30.0;
/// Readings a plateau needs inside its window (the sampler runs once a second), so a gap in
/// sampling cannot pass for a flat peak.
const COLD_PLATEAU_SAMPLES: usize = 20;
/// Recent rolling window over which a plateaued job's footprint must stay below its peak
/// before its admission reservation decays toward `with_margin(recent_max)`.
const DECAY_WINDOW_SECONDS: f64 = 20.0;
/// Minimum readings in `DECAY_WINDOW_SECONDS` so sampling gaps cannot pass for a drop.
const DECAY_WINDOW_SAMPLES: usize = 15;
/// Smooth linear ramp duration from `with_margin(peak)` down to the decay target (seconds).
const DECAY_RAMP_SECONDS: f64 = 15.0;
/// Floor for post-peak reservation decay as a fraction (`1 / DECAY_FLOOR_DIVISOR` = 20%)
/// of `with_margin(peak)`.
const DECAY_FLOOR_DIVISOR: u64 = 5;

pub type Id = u64;

#[derive(Clone, Copy)]
pub(crate) struct Reservation {
    pub pgid: i32,
    pub start_us: u64,
    pub limit: ReservationLimit,
}

#[derive(Clone, Copy)]
pub(crate) enum ReservationLimit {
    Learned(u64),
    Cold(u64),
}

/// One reading, as the queue sees it.
#[derive(Clone, Copy, Debug)]
pub struct Sample {
    /// Engine time, seconds.
    pub time: f64,
    /// Seconds since the Unix epoch, for what is shown to people.
    pub wall: f64,
    pub ram: u64,
    /// `kern.memorystatus_level`: the percent of memory the kernel counts as available.
    pub level: i32,
    /// Compressor occupancy as a fraction of the closer limit.
    pub occupancy: f64,
    /// The engine's own test for tight memory.
    pub tight: bool,
    /// The engine holds at least one frozen job.
    pub frozen: bool,
    /// Real VM memory breakdown from `host_statistics64`; `None` for legacy level-only samples.
    pub vm: Option<VmMemory>,
}

impl Sample {
    /// Logical anonymous memory in use on the same 1:1 uncompressed basis as process footprints,
    /// falling back to `kern.memorystatus_level` when VM statistics are unavailable.
    pub fn used(&self) -> u64 {
        match self.vm {
            Some(vm) => vm
                .internal
                .saturating_add(vm.comp_uncomp)
                .saturating_add(vm.comp_swapped),
            None => {
                let in_use = 100 - i128::from(self.level.clamp(0, 100));
                (i128::from(self.ram) * in_use / 100) as u64
            }
        }
    }

    /// Logical memory ceiling at the engine's tight line (`100 - tight_level` percent of RAM
    /// occupied by wired + compressed memory), reserving XNU's `10/27` protected file-cache
    /// share of available memory and translating the compressor budget into uncompressed bytes
    /// via the bounded live in-RAM compression ratio. Falls back to `100 - tight_level` of RAM
    /// for level-only samples.
    pub(crate) fn cap_ceiling(&self, policy: &Policy) -> u64 {
        self.ceilings(policy).0
    }

    /// Returns `(logical_ceiling, physical_ceiling)`. `logical_ceiling` includes bounded in-RAM
    /// compression credit for checks that account for background memory; `physical_ceiling`
    /// excludes compression credit and never exceeds the tight line (`100 - tight_level` of RAM),
    /// for timed-out exclusive checks that ignore background memory (#38).
    fn ceilings(&self, policy: &Policy) -> (u64, u64) {
        let tight_used = percent(self.ram, (100 - policy.tight_level.clamp(0, 100)) as u64);
        let Some(vm) = self.vm else {
            return (tight_used, tight_used);
        };
        let available = self.ram.saturating_sub(tight_used.max(vm.wired));
        let file_cache_min =
            (u128::from(available) * FILE_CACHE_MIN_NUM / FILE_CACHE_MIN_DEN) as u64;
        let uncompressed = available.saturating_sub(file_cache_min);
        let comp_budget = tight_used.saturating_sub(vm.wired);
        let ratio = if vm.comp_occ >= MIN_COMP_SAMPLE && vm.comp_uncomp > 0 {
            (vm.comp_uncomp as f64 / vm.comp_occ as f64).clamp(1.0, MAX_COMP_RATIO)
        } else {
            DEFAULT_COMP_RATIO
        };
        let compressed = (comp_budget as f64 * ratio) as u64;
        let logical = uncompressed.saturating_add(compressed);
        let physical = tight_used.min(uncompressed.saturating_add(comp_budget));
        (logical, physical)
    }
}

fn percent(ram: u64, percent: u64) -> u64 {
    (u128::from(ram) * u128::from(percent) / 100) as u64
}

/// Recent (time, memory in use) readings in a fixed array, so a step never allocates.
#[derive(Clone, Debug)]
struct History {
    buf: [(f64, u64); HISTORY],
    len: usize,
}

impl History {
    fn new() -> History {
        History {
            buf: [(0.0, 0); HISTORY],
            len: 0,
        }
    }

    fn push(&mut self, time: f64, used: u64) {
        // A clock that went backwards starts the history over rather than mixing two timelines.
        if self.buf[..self.len].last().is_some_and(|&(t, _)| time < t) {
            self.len = 0;
        }
        if self.len == HISTORY {
            self.buf.copy_within(1.., 0);
            self.len -= 1;
        }
        self.buf[self.len] = (time, used);
        self.len += 1;
    }

    /// The mean of the readings of the last `window` seconds; the newest is always among them.
    fn average(&self, now: f64, window: f64) -> u64 {
        let (sum, count) = self.buf[..self.len]
            .iter()
            .filter(|&&(t, _)| now - t < window)
            .fold((0u128, 0u128), |(sum, count), &(_, used)| {
                (sum + u128::from(used), count + 1)
            });
        sum.checked_div(count).unwrap_or(0) as u64
    }
}

/// Admission order for waiting requests, from first to last.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum RequestClass {
    Ci,
    #[default]
    Default,
}

impl RequestClass {
    const CI_NAME: &str = "ci";

    pub(crate) fn field(self) -> Option<&'static str> {
        match self {
            Self::Ci => Some(Self::CI_NAME),
            Self::Default => None,
        }
    }
}

impl std::str::FromStr for RequestClass {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            Self::CI_NAME => Ok(Self::Ci),
            _ => Err("expected ci"),
        }
    }
}

/// A command waiting for its turn.
#[derive(Clone, Debug)]
pub struct Waiting {
    pub id: Id,
    /// Who asked: the agent the client runs under, else the client's parent.
    pub session: i32,
    pub label: String,
    pub signature: String,
    pub class: RequestClass,
    /// Wall-clock seconds when it asked.
    pub since: f64,
    stalled: bool,
    /// Where its wait has gone, up to `accounted` (wall-clock seconds).
    wait: WaitTimes,
    accounted: f64,
    /// The reason given at the latest admission decision: it holds until the next one.
    reason: WaitReason,
    /// Its need at that decision.
    reason_need: u64,
}

impl Waiting {
    /// Charges the time since the last decision to the reason that decision gave, then holds
    /// `reason` from `wall` on.
    fn account(&mut self, wall: f64, reason: WaitReason, need: u64) {
        self.wait
            .add(self.reason, wall - self.accounted, self.reason_need);
        self.accounted = self.accounted.max(wall);
        self.reason = reason;
        self.reason_need = need;
    }
}

#[derive(Clone, Copy)]
struct Estimate {
    demand: Demand,
    need: u64,
    /// The need is the unmeasured default, not a learned peak.
    cold: bool,
    measuring: bool,
}

#[derive(Clone, Debug)]
struct Footprint {
    time: f64,
    bytes: u64,
    peak: u64,
    /// Earliest time the admission charge can drop again after renewed growth.
    discount_not_before: f64,
}

/// A command that has been told to start, until it ends.
#[derive(Clone, Debug)]
pub struct Running {
    pub id: Id,
    pub session: i32,
    pub label: String,
    pub signature: String,
    /// Wall-clock seconds when it was admitted.
    pub since: f64,
    /// Engine seconds when it was admitted.
    pub admitted: f64,
    /// How long it waited, seconds.
    pub waited: f64,
    /// Where that wait went.
    pub wait: WaitTimes,
    /// Reservation at admission, also the limit used to identify unexpected growth.
    pub need: u64,
    cold: bool,
    exclusive: Option<ExclusiveAdmission>,
    /// Taken back from an earlier daemon, which may have let it run alone: one whose need is
    /// at or over the cap holds new work back as an exclusive admission does.
    resumed: bool,
    backfill_for: Option<Id>,
    /// An unprofiled job allowed to share a protected head's predicted start.
    probing: bool,
    runtime_ms: Option<u64>,
    /// Its process group, once the client has said and the daemon has checked.
    pub pgid: Option<i32>,
    /// When the leader of that group started (microseconds since the epoch): with the pgid,
    /// the group's identity for as long as it is measured.
    pub leader_start_us: u64,
    /// The most memory its group has been seen to use.
    pub peak: u64,
    stopped: bool,
    /// Recent footprint samples, including the last one at or before the window's start.
    footprints: VecDeque<Footprint>,
    /// The peak when the plateau first qualified for a lower admission charge.
    plateau_peak: Option<NonZeroU64>,
    /// Smoothly decayed admission charge once recent footprint stays strictly below `peak`.
    decayed_charge: Option<u64>,
    /// Lowest recent-window max achieved while decaying; >5% regrowth above this snaps back.
    decay_ref: Option<u64>,
}

fn with_margin(bytes: u64) -> u64 {
    bytes.saturating_add(bytes.div_ceil(10))
}

fn backfill_end(now: f64, runtime_ms: u64) -> f64 {
    let runtime = runtime_ms as f64 / 1000.0;
    now + runtime + (runtime * 0.25).max(0.25)
}

fn protects_start(waited: f64, runtime_ms: Option<u64>) -> bool {
    waited >= HEAD_PRIORITY_WAIT_SECONDS || runtime_ms.is_some()
}

fn peak_grew(baseline: u64, peak: u64) -> bool {
    // One twentieth is the maximum 5% increase from the window's starting peak.
    peak > baseline.saturating_add(baseline / 20)
}

impl Running {
    /// Most recent observation, even if this tick could not measure the group.
    pub(crate) fn latest_footprint(&self) -> Option<u64> {
        self.footprints.back().map(|sample| sample.bytes)
    }

    fn current(&self, sample_time: f64) -> Option<u64> {
        self.footprints
            .back()
            .filter(|sample| sample.time == sample_time)
            .map(|sample| sample.bytes)
    }

    /// Memory charged for admission. The brake ranks against `limit()`.
    pub(crate) fn reservation(&self, sample_time: f64) -> u64 {
        let measured = with_margin(self.peak);
        if self.plateau_peak.is_some()
            && self.current(sample_time).is_some()
            && self.has_plateaued()
        {
            self.decayed_charge.map_or(measured, |d| d.min(measured))
        } else {
            self.need.max(measured)
        }
    }

    fn has_plateaued(&self) -> bool {
        self.footprints.len() >= COLD_PLATEAU_SAMPLES
            && self
                .footprints
                .back()
                .zip(self.footprints.front())
                .is_some_and(|(latest, baseline)| {
                    latest.time - baseline.time >= COLD_PLATEAU_SECONDS
                        && !peak_grew(baseline.peak, latest.peak)
                })
    }

    fn recent_window_max(&self, now: f64) -> Option<u64> {
        let start = self
            .footprints
            .iter()
            .rposition(|sample| now - sample.time >= DECAY_WINDOW_SECONDS)?;
        if self.footprints.len() - start < DECAY_WINDOW_SAMPLES {
            return None;
        }
        self.footprints
            .iter()
            .skip(start)
            .map(|sample| sample.bytes)
            .max()
    }

    fn update_decay(&mut self, now: f64, prev_time: Option<f64>) {
        if self.plateau_peak.is_none() || !self.has_plateaued() {
            self.decayed_charge = None;
            self.decay_ref = None;
            return;
        }
        let Some(recent_max) = self.recent_window_max(now) else {
            self.decayed_charge = None;
            self.decay_ref = None;
            return;
        };
        let peak_charge = with_margin(self.peak);
        let floor = peak_charge / DECAY_FLOOR_DIVISOR;
        let target = with_margin(recent_max).max(floor).min(peak_charge);
        if self.decayed_charge.is_none() && !peak_grew(recent_max, self.peak) {
            return;
        }
        if target >= peak_charge {
            self.decayed_charge = None;
            self.decay_ref = None;
            return;
        }
        self.decay_ref = Some(self.decay_ref.map_or(recent_max, |r| r.min(recent_max)));
        let current = self.decayed_charge.unwrap_or(peak_charge);
        if target >= current {
            self.decayed_charge = Some(target);
        } else {
            let dt = prev_time.map_or(1.0, |prev| (now - prev).clamp(0.0, DECAY_RAMP_SECONDS));
            let span = peak_charge - target;
            let step = ((span as f64) * (dt / DECAY_RAMP_SECONDS)).ceil() as u64;
            self.decayed_charge = Some(current.saturating_sub(step).max(target));
        }
    }

    fn restart_plateau(&mut self) {
        self.stopped = true;
        self.plateau_peak = None;
        self.decayed_charge = None;
        self.decay_ref = None;
        let older = self.footprints.len().saturating_sub(1);
        self.footprints.drain(..older);
    }

    pub(crate) fn limit(&self) -> ReservationLimit {
        if self.cold {
            ReservationLimit::Cold(self.need)
        } else {
            ReservationLimit::Learned(self.need)
        }
    }

    fn expected_end(&self, now: f64) -> Option<f64> {
        let end = self.admitted + self.runtime_ms? as f64 / 1000.0;
        (end > now).then_some(end)
    }
}

/// What `Scheduler::release` took out.
#[derive(Debug)]
pub enum Released {
    Waiting(Waiting),
    Running(Running),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExclusiveAdmission {
    Alone,
    Reservations,
    TimedOut,
}

impl ExclusiveAdmission {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Alone => "no other jobs running",
            Self::Reservations => "background and reservations fit under the maximum cap",
            Self::TimedOut => "held the turn for 10 minutes and memory pressure is calm",
        }
    }
}

/// Why a request is still waiting, as of the latest admission decision.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WaitReason {
    /// No sample yet, or a reply from a daemon that does not give reasons.
    #[default]
    Unspecified,
    Tight,
    Frozen,
    Measuring,
    Cap {
        used: u64,
        reserved: u64,
        cap: u64,
    },
    Protected,
    Capacity,
    Behind,
}

impl std::fmt::Display for WaitReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let gib = |bytes| bytes as f64 / GIB as f64;
        match *self {
            Self::Unspecified => Ok(()),
            Self::Tight => f.write_str("memory is tight"),
            Self::Frozen => f.write_str("a job is frozen"),
            Self::Measuring => f.write_str("first run of this command is still being measured"),
            Self::Protected => f.write_str("fits now but held for the first request"),
            Self::Capacity => f.write_str("insufficient room under the cap"),
            Self::Behind => f.write_str("behind another request"),
            Self::Cap {
                used,
                reserved,
                cap,
            } => write!(
                f,
                "insufficient room under the cap ({:.1} GiB background + {:.1} GiB reserved of a {:.1} GiB cap)",
                gib(used),
                gib(reserved),
                gib(cap)
            ),
        }
    }
}

/// Where a request's wait went: seconds under each reason it was given, as the queue
/// explained them to its client. The seconds add up to the whole wait.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct WaitTimes {
    /// First in line, with no room for it under the cap.
    pub first_without_room: f64,
    /// The most memory it lacked while first in line: background, reservations and its own
    /// need, less the cap.
    pub most_short: u64,
    /// Behind another request, and with no room for it either.
    pub behind_without_room: f64,
    /// It fitted, but was held to protect the first request's start.
    pub held_for_first: f64,
    /// Behind another request while there was room for it.
    pub behind: f64,
    pub tight: f64,
    pub frozen: f64,
    pub measuring: f64,
    /// Before any reason was given: no reading yet, or between arrival and the first decision.
    pub unexplained: f64,
}

impl WaitTimes {
    /// Charges `seconds` to `reason`, given to a request that needs `need` bytes.
    pub(crate) fn add(&mut self, reason: WaitReason, seconds: f64, need: u64) {
        let bucket = match reason {
            WaitReason::Cap { .. } => &mut self.first_without_room,
            WaitReason::Capacity => &mut self.behind_without_room,
            WaitReason::Protected => &mut self.held_for_first,
            WaitReason::Behind => &mut self.behind,
            WaitReason::Tight => &mut self.tight,
            WaitReason::Frozen => &mut self.frozen,
            WaitReason::Measuring => &mut self.measuring,
            WaitReason::Unspecified => &mut self.unexplained,
        };
        *bucket += seconds.max(0.0);
        if let WaitReason::Cap {
            used,
            reserved,
            cap,
        } = reason
        {
            let short = used
                .saturating_add(reserved)
                .saturating_add(need)
                .saturating_sub(cap);
            self.most_short = self.most_short.max(short);
        }
    }
}

/// The parts of a wait that lasted at least a second, in one fixed order so that lines can be
/// compared, then the shorter parts together. Nothing is written for a wait under a second.
impl std::fmt::Display for WaitTimes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shorter = 0.0;
        let parts = [
            (self.first_without_room, "first in line without room"),
            (self.behind_without_room, "behind without room"),
            (self.held_for_first, "fitted but held for the first request"),
            (self.behind, "behind another request"),
            (self.tight, "memory tight"),
            (self.frozen, "a job frozen"),
            (self.measuring, "first run being measured"),
            (self.unexplained, "not yet explained"),
        ];
        let mut first = true;
        for (seconds, what) in parts {
            if seconds < 1.0 {
                shorter += seconds;
                continue;
            }
            f.write_str(if first { "" } else { ", " })?;
            write!(f, "{seconds:.0}s {what}")?;
            if first && self.first_without_room >= 1.0 && self.most_short > 0 {
                write!(
                    f,
                    " (short by up to {:.1} GiB)",
                    self.most_short as f64 / GIB as f64
                )?;
            }
            first = false;
        }
        if shorter >= 1.0 {
            f.write_str(if first { "" } else { ", " })?;
            write!(
                f,
                "{shorter:.0}s under reasons that each lasted under a second"
            )?;
        }
        Ok(())
    }
}

/// A request waiting for its turn, as it is shown to the world.
#[derive(Default)]
pub struct Place {
    pub id: Id,
    /// Counts from 1 in queue order.
    pub position: usize,
    pub need: u64,
    pub cold: bool,
    pub reason: WaitReason,
    pub session: i32,
    pub since: f64,
    pub label: String,
    pub class: RequestClass,
    pub(crate) stalled: bool,
    runtime_ms: Option<u64>,
}

/// A command that has been told to start, as it is shown to the world.
#[derive(Default)]
pub struct Admitted {
    pub id: Id,
    pub session: i32,
    pub since: f64,
    /// 0 until the client has said which group it runs as.
    pub pgid: i32,
    pub peak: u64,
    /// Group footprint in the latest sample, if available.
    pub current: Option<u64>,
    /// At least one member was stopped at the last observation.
    pub stopped: bool,
    /// How long it waited, in seconds.
    pub waited: f64,
    /// Where that wait went.
    pub wait: WaitTimes,
    /// Current reservation charged for admission.
    pub need: u64,
    pub label: String,
    pub(crate) exclusive: Option<ExclusiveAdmission>,
}

/// Where the queue stands, copied out of the scheduler so that it can be read, shown and
/// worked out from without holding whatever the scheduler is shared behind. Its buffers are
/// reused: refilling it allocates only when the queue has grown.
#[derive(Default)]
pub struct Snapshot {
    pub ram: u64,
    /// 0 before the first reading.
    pub cap: u64,
    pub used: u64,
    /// In queue order.
    pub waiting: Vec<Place>,
    pub running: Vec<Admitted>,
}

/// Total admission priority order (smaller = admitted first):
/// 1. Request class (`Ci` before `Default`).
/// 2. Aged requests (`waited >= HEAD_PRIORITY_WAIT_SECONDS`) ahead of young requests,
///    bounding wait time so shorter jobs cannot starve.
/// 3. Among young requests in the same class, longest learned runtime first (LPT) to
///    minimize batch makespan; aged requests stay strictly FIFO.
/// 4. First-attempt timestamp (`since`), then arrival id (`id`) as a unique tie-breaker.
fn waiting_priority_cmp(
    a: (RequestClass, f64, Option<u64>, Id),
    b: (RequestClass, f64, Option<u64>, Id),
    wall: f64,
) -> std::cmp::Ordering {
    let a_aged = wall - a.1 >= HEAD_PRIORITY_WAIT_SECONDS;
    let b_aged = wall - b.1 >= HEAD_PRIORITY_WAIT_SECONDS;
    a.0.cmp(&b.0)
        .then_with(|| b_aged.cmp(&a_aged))
        .then_with(|| {
            if a_aged {
                std::cmp::Ordering::Equal
            } else {
                b.2.unwrap_or(0).cmp(&a.2.unwrap_or(0))
            }
        })
        .then_with(|| a.1.total_cmp(&b.1))
        .then_with(|| a.3.cmp(&b.3))
}

/// Makes `rows` exactly `len` long, keeping the rows (and what they own) it already has.
fn refit<T: Default>(rows: &mut Vec<T>, len: usize) {
    rows.truncate(len);
    while rows.len() < len {
        rows.push(T::default());
    }
}

pub struct Scheduler {
    waiting: Vec<Waiting>,
    running: Vec<Running>,
    history: History,
    background: History,
    /// None until the first reading says how much RAM there is.
    cap: Option<u64>,
    /// Lower cap learned under tight memory; `None` tracks `cap_ceiling` directly.
    learned_cap: Option<u64>,
    cap_ceiling: u64,
    /// Uncompressed ceiling (no compression credit, bounded by the tight line) for timed-out
    /// exclusive checks that ignore background memory (#38).
    physical_ceiling: u64,
    /// The latest reading reaches the freeze tier or is critical.
    freeze_pressure: bool,
    min_job_bytes: u64,
    tight_level: i32,
    ram: u64,
    /// Background memory averaged over the last `USED_WINDOW`.
    used: u64,
    /// Engine time of the latest admission decision, wall clock for aging, and stop conditions.
    now: f64,
    wall: f64,
    tight: bool,
    frozen: bool,
    /// The last time memory was tight or the cap was probed: what the 60 s count runs from.
    quiet_since: f64,
    next_id: Id,
    /// The head holding the turn and when it took it, even if the cap is probed up.
    exclusive_turn: Option<(Id, f64)>,
    sample_time: f64,
    measured_background: u64,
    /// Reused to put the waiting requests in admission order: (index, need, measuring,
    /// learned runtime).
    order: Vec<(usize, u64, bool, Option<u64>)>,
}

/// The requests met so far while explaining the queue in admission order.
#[derive(Default)]
struct Explainer {
    /// A request that is not being measured has been met: it is first in line.
    head_seen: bool,
    /// The first in line protects its start from requests behind it that fit.
    protected: bool,
}

impl Default for Scheduler {
    fn default() -> Scheduler {
        Scheduler::new()
    }
}

impl Scheduler {
    pub fn new() -> Scheduler {
        Scheduler {
            waiting: Vec::new(),
            running: Vec::new(),
            history: History::new(),
            background: History::new(),
            cap: None,
            learned_cap: None,
            cap_ceiling: 0,
            physical_ceiling: 0,
            freeze_pressure: false,
            min_job_bytes: Policy::default().min_job_bytes,
            tight_level: Policy::default().tight_level,
            ram: 0,
            used: 0,
            now: 0.0,
            wall: 0.0,
            tight: false,
            frozen: false,
            quiet_since: 0.0,
            next_id: 0,
            exclusive_turn: None,
            sample_time: 0.0,
            measured_background: 0,
            order: Vec::new(),
        }
    }

    /// The memory the commands may use together, as learned; None before the first reading.
    pub fn cap(&self) -> Option<u64> {
        self.cap
    }

    /// Lower cap currently learned below the ceiling, if any.
    pub(crate) fn learned_cap(&self) -> Option<u64> {
        self.learned_cap
    }

    /// Restores an age- and RAM-checked cap before the first step.
    pub(crate) fn restore_cap(&mut self, bytes: u64, sample: &Sample, policy: &Policy) {
        let ceiling = sample.cap_ceiling(policy);
        if bytes <= ceiling {
            self.learned_cap = (bytes < ceiling).then_some(bytes);
            self.cap = Some(bytes);
            self.quiet_since = sample.time;
        }
    }

    /// Memory in use over the last 5 s, as of the last step.
    pub fn used(&self) -> u64 {
        self.used
    }

    pub fn ram(&self) -> u64 {
        self.ram
    }

    pub fn waiting(&self) -> &[Waiting] {
        &self.waiting
    }

    pub fn running(&self) -> &[Running] {
        &self.running
    }

    /// Put CI first, then order each class by first attempt, with receipt order breaking ties.
    pub fn enqueue(
        &mut self,
        session: i32,
        label: String,
        signature: String,
        class: RequestClass,
        wall: f64,
    ) -> Id {
        self.next_id += 1;
        let at = self
            .waiting
            .partition_point(|w| (w.class, w.since) <= (class, wall));
        self.waiting.insert(
            at,
            Waiting {
                id: self.next_id,
                session,
                label,
                signature,
                class,
                since: wall,
                stalled: false,
                wait: WaitTimes::default(),
                accounted: wall,
                reason: WaitReason::Unspecified,
                reason_need: 0,
            },
        );
        self.next_id
    }

    pub(crate) fn sample_time(&self) -> f64 {
        self.sample_time
    }

    /// The request ends: it stops waiting, or it stops running. None if it is not known.
    pub fn release(&mut self, id: Id) -> Option<Released> {
        if let Some(at) = self.waiting.iter().position(|w| w.id == id) {
            if self.exclusive_turn.is_some_and(|(head, _)| head == id) {
                self.exclusive_turn = None;
            }
            return Some(Released::Waiting(self.waiting.remove(at)));
        }
        let at = self.running.iter().position(|r| r.id == id)?;
        Some(Released::Running(self.running.remove(at)))
    }

    /// The admitted command runs as this process group, whose leader started at
    /// `leader_start_us`. False if `id` is not admitted.
    pub fn started(&mut self, id: Id, pgid: i32, leader_start_us: u64) -> bool {
        let Some(job) = self.running.iter_mut().find(|r| r.id == id) else {
            return false;
        };
        job.pgid = Some(pgid);
        job.leader_start_us = leader_start_us;
        true
    }

    /// The admission's groups are using `bytes` at engine time `now`, the sample's own
    /// time (the scheduler's clock has not moved to it yet when the broker measures).
    pub fn observe(&mut self, id: Id, bytes: u64, now: f64) {
        if let Some(job) = self.running.iter_mut().find(|r| r.id == id) {
            job.stopped = false;
            if bytes == 0 {
                return;
            }
            let prev_time = job.footprints.back().map(|sample| sample.time);
            let decay_regrew = job
                .decay_ref
                .is_some_and(|baseline| peak_grew(baseline, bytes));
            while job
                .footprints
                .get(1)
                .is_some_and(|sample| now - sample.time >= COLD_PLATEAU_SECONDS)
            {
                job.footprints.pop_front();
            }
            job.peak = job.peak.max(bytes);
            let discount_not_before =
                if decay_regrew
                    || job.footprints.front().zip(job.plateau_peak).is_some_and(
                        |(first, plateau)| peak_grew(first.peak.min(plateau.get()), job.peak),
                    )
                {
                    job.plateau_peak = None;
                    job.decayed_charge = None;
                    job.decay_ref = None;
                    now + COLD_PLATEAU_SECONDS
                } else {
                    job.footprints
                        .back()
                        .map_or(now, |sample| sample.discount_not_before)
                };
            job.footprints.push_back(Footprint {
                time: now,
                bytes,
                peak: job.peak,
                discount_not_before,
            });
            if job.plateau_peak.is_none() && now >= discount_not_before && job.has_plateaued() {
                job.plateau_peak = NonZeroU64::new(job.peak);
            }
            job.update_decay(now, prev_time);
        }
    }

    /// The group was stopped when measured (frozen by the brake, or suspended): a stopped
    /// group's flat footprint says nothing about whether it has finished growing, so its
    /// plateau window starts again from this reading. The reading itself stays: it is this
    /// tick's attributed memory.
    pub(crate) fn restart_plateau(&mut self, id: Id) {
        if let Some(job) = self.running.iter_mut().find(|r| r.id == id) {
            job.restart_plateau();
        }
    }

    fn estimate(&self, job: &Waiting, learned: &dyn Fn(&str) -> Demand) -> Estimate {
        let demand = learned(&job.signature);
        let base_cap = percent(self.ram, (100 - self.tight_level.clamp(0, 100)) as u64);
        let cold_default = (4 * GIB).max(self.cap.unwrap_or(0).min(base_cap) / 8);
        // Another label's peak can be any command sharing this signature, a full suite as
        // well as one test file: it may lower the cold default but never raise it.
        let (mut need, cold) = match demand.bytes.map(with_margin) {
            Some(need) if !demand.borrowed || need < cold_default => (need, false),
            _ => (cold_default, true),
        };
        let mut measuring = false;
        if !demand.has_profile() {
            let mut plateaued = false;
            let mut peak = 0;
            for sibling in self.running.iter().filter(|r| r.signature == job.signature) {
                measuring = true;
                peak = peak.max(sibling.peak);
                plateaued |= sibling.has_plateaued();
            }
            if plateaued {
                measuring = false;
                need = need.max(with_margin(peak));
            }
        }
        Estimate {
            demand,
            need,
            cold,
            measuring,
        }
    }

    /// Siblings waiting for a profile or a peak plateau yield their turn.
    /// Within a class, aged requests stay FIFO while young requests prefer longest learned
    /// runtime first (LPT) to minimize batch makespan.
    fn next_for_admission(
        &self,
        wall: f64,
        learned: &dyn Fn(&str) -> Demand,
    ) -> Option<(usize, Estimate)> {
        self.waiting
            .iter()
            .enumerate()
            .filter_map(|(at, job)| {
                let estimate = self.estimate(job, learned);
                (!estimate.measuring).then_some((at, job, estimate))
            })
            .min_by(|(_, a, ae), (_, b, be)| {
                waiting_priority_cmp(
                    (a.class, a.since, ae.demand.runtime_ms, a.id),
                    (b.class, b.since, be.demand.runtime_ms, b.id),
                    wall,
                )
            })
            .map(|(at, _, estimate)| (at, estimate))
    }

    fn reserved(&self) -> u64 {
        self.running.iter().fold(0, |sum, job| {
            sum.saturating_add(job.reservation(self.sample_time))
        })
    }

    /// Unknown and overdue jobs promise no release. A known completion only creates a
    /// backfill window if the head can start with every still-committed job present.
    /// Returns the head's earliest start and the memory still reserved then, keeping
    /// earlier backfills for this head budgeted unless their margined runtime ends by
    /// that start.
    fn earliest_start(&self, head_id: Id, head_need: u64) -> Option<(f64, u64)> {
        let mut completions: Vec<_> = self
            .running
            .iter()
            .filter_map(|job| job.expected_end(self.now).map(|end| (end, job)))
            .collect();
        completions.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));

        let mut memory = self.reserved();
        let mut left = self.running.len();
        let mut i = 0;
        while i < completions.len() {
            let end = completions[i].0;
            while i < completions.len() && completions[i].0.total_cmp(&end).is_eq() {
                left -= 1;
                memory = memory.saturating_sub(completions[i].1.reservation(self.sample_time));
                i += 1;
            }
            if left == 0 || self.fits_memory(head_need, memory) {
                let reserved = completions[..i]
                    .iter()
                    .filter(|(_, job)| {
                        job.backfill_for == Some(head_id)
                            && job
                                .runtime_ms
                                .is_none_or(|ms| backfill_end(job.admitted, ms) > end)
                    })
                    .fold(memory, |sum, (_, job)| {
                        sum.saturating_add(job.reservation(self.sample_time))
                    });
                return Some((end, reserved));
            }
        }
        None
    }

    fn exclusive(&self, need: u64) -> bool {
        need >= self.cap.unwrap_or(u64::MAX)
    }

    fn exclusive_admission(
        &self,
        need: u64,
        reserved: u64,
        since: f64,
    ) -> Option<ExclusiveAdmission> {
        if self.running.is_empty() {
            Some(ExclusiveAdmission::Alone)
        } else if self.now - self.sample_time > FRESH_SAMPLE_SECONDS {
            None
        } else if !self.freeze_pressure
            && self
                .measured_background
                .saturating_add(reserved)
                .saturating_add(need)
                < self.cap_ceiling
        {
            // A cap that fell back under freeze-tier pressure must not start a waiting job
            // beside other jobs until the pressure clears.
            Some(ExclusiveAdmission::Reservations)
        } else if self.now - since >= EXCLUSIVE_WAIT_SECONDS
            // Other work's memory may be ignored after the wait; our own reservations may not
            // pass the physical tight line without compression credit (#38).
            && reserved.saturating_add(need) < self.physical_ceiling
        {
            Some(ExclusiveAdmission::TimedOut)
        } else {
            None
        }
    }

    /// Without a completion estimate, assume every incumbent that could coexist with
    /// the head after a plateau might still be running when it starts. Budget its
    /// current charge and require backfills to fit now.
    fn fits_spare(&self, head_id: Id, head_need: u64, candidate: Estimate) -> bool {
        let mut memory = head_need.saturating_add(candidate.need);
        for job in &self.running {
            let current = job.reservation(self.sample_time);
            if job.backfill_for == Some(head_id)
                || self.fits_memory(head_need, with_margin(job.peak).min(current))
            {
                memory = memory.saturating_add(current);
            }
        }
        self.fits_memory(memory, 0)
    }

    fn fits_memory(&self, need: u64, reserved: u64) -> bool {
        self.used.saturating_add(reserved).saturating_add(need) < self.cap.unwrap_or(0)
    }

    /// A command whose learned peak is below the engine's freeze minimum: the brake would never
    /// freeze it. Compared without the reservation margin, which the engine does not see.
    fn below_freeze_minimum(&self, estimate: Estimate) -> bool {
        estimate
            .demand
            .bytes
            .is_some_and(|bytes| bytes < self.min_job_bytes)
    }

    /// Marks old requests still waiting after admission, and yields each once per idle spell.
    pub(crate) fn new_stalls(&mut self, wall: f64) -> impl Iterator<Item = &Waiting> {
        let waiting = if self.running.is_empty() {
            self.waiting.as_mut_slice()
        } else {
            &mut []
        };
        waiting.iter_mut().filter_map(move |job| {
            if !job.stalled && wall - job.since > STALL_WAIT_SECONDS {
                job.stalled = true;
                Some(&*job)
            } else {
                None
            }
        })
    }

    /// Copies the queue in admission priority order and each admitted job's current reservation.
    pub fn snapshot(&self, learned: &dyn Fn(&str) -> Demand, out: &mut Snapshot) {
        out.ram = self.ram;
        out.cap = self.cap.unwrap_or(0);
        out.used = self.used;
        refit(&mut out.waiting, self.waiting.len());
        let reserved = self.reserved();
        for (w, place) in self.waiting.iter().zip(&mut out.waiting) {
            place.id = w.id;
            let estimate = self.estimate(w, learned);
            place.need = estimate.need;
            place.cold = estimate.cold;
            place.reason = if estimate.measuring {
                WaitReason::Measuring
            } else {
                WaitReason::Unspecified
            };
            place.session = w.session;
            place.since = w.since;
            place.label.clone_from(&w.label);
            place.class = w.class;
            place.stalled = w.stalled;
            place.runtime_ms = estimate.demand.runtime_ms;
        }
        let wall = self.wall;
        out.waiting.sort_unstable_by(|a, b| {
            waiting_priority_cmp(
                (a.class, a.since, a.runtime_ms, a.id),
                (b.class, b.since, b.runtime_ms, b.id),
                wall,
            )
        });
        let mut line = Explainer::default();
        for (index, place) in out.waiting.iter_mut().enumerate() {
            place.position = index + 1;
            place.reason = self.explain(
                &mut line,
                reserved,
                wall,
                place.reason == WaitReason::Measuring,
                place.need,
                place.since,
                place.runtime_ms,
            );
        }

        refit(&mut out.running, self.running.len());
        for (row, r) in out.running.iter_mut().zip(&self.running) {
            row.id = r.id;
            row.session = r.session;
            row.since = r.since;
            row.pgid = r.pgid.unwrap_or(0);
            row.peak = r.peak;
            row.current = r.current(self.sample_time);
            row.stopped = r.stopped;
            row.waited = r.waited;
            row.wait = r.wait;
            row.need = r.reservation(self.sample_time);
            row.label.clone_from(&r.label);
            row.exclusive = r.exclusive;
        }
    }

    /// Takes one reading and admits every request that fits. Clears `out`, then appends the
    /// admitted ids in order. Allocation-free when nobody is waiting.
    pub fn step(&mut self, s: &Sample, learned: &dyn Fn(&str) -> Demand, out: &mut Vec<Id>) {
        let policy = Policy::default();
        self.step_at(
            s,
            s.time,
            &policy,
            policy.freeze_occupancy_tripped(s.tight, s.occupancy),
            learned,
            out,
        );
    }

    pub(crate) fn step_at(
        &mut self,
        s: &Sample,
        decision_time: f64,
        policy: &Policy,
        freeze_pressure: bool,
        learned: &dyn Fn(&str) -> Demand,
        out: &mut Vec<Id>,
    ) {
        let now = s.time;
        self.sample_time = now;
        self.wall = s.wall;
        let measured_memory = s.used();
        self.ram = s.ram;
        self.tight = s.tight;
        self.frozen = s.frozen;
        self.freeze_pressure = freeze_pressure;
        self.min_job_bytes = policy.min_job_bytes;
        self.tight_level = policy.tight_level;
        let (logical, physical) = s.ceilings(policy);
        self.cap_ceiling = logical;
        self.physical_ceiling = physical;
        if self.cap.is_none() {
            self.quiet_since = now;
        }
        let attributable = self
            .running
            .iter()
            .filter_map(|job| job.current(now))
            .fold(0u64, u64::saturating_add);
        self.measured_background = measured_memory.saturating_sub(attributable);
        self.history.push(now, measured_memory);
        self.background.push(now, self.measured_background);
        self.used = self.background.average(now, USED_WINDOW);
        if s.tight {
            // Tight readings, including freeze-tier pressure, replace any probed cap.
            let learned = self.history.average(now, CAP_WINDOW).min(self.cap_ceiling);
            self.learned_cap = (learned < self.cap_ceiling).then_some(learned);
            self.quiet_since = now;
        }
        let cap = self
            .learned_cap
            .map_or(self.cap_ceiling, |learned| learned.min(self.cap_ceiling));
        self.cap = Some(cap);

        // Held back by a learned cap and nothing else, for a minute of quiet: try a little more.
        if !s.tight
            && !s.frozen
            && !self.freeze_pressure
            && !self.running.is_empty()
            && now - self.quiet_since >= PROBE_AFTER
            && self
                .next_for_admission(s.wall, learned)
                .is_some_and(|(_, estimate)| !self.fits_memory(estimate.need, self.reserved()))
        {
            if let Some(current) = self.learned_cap {
                let next = current.saturating_add(percent(s.ram, PROBE_PERCENT));
                if next >= self.cap_ceiling {
                    self.learned_cap = None;
                    self.cap = Some(self.cap_ceiling);
                } else {
                    self.learned_cap = Some(next);
                    self.cap = Some(next);
                }
            }
            self.quiet_since = now;
        }
        self.admit_now(decision_time, s.wall, learned, out);
    }

    /// Uses the latest sample's memory and stop conditions, without changing history or the
    /// learned cap. Before the first sample, nothing starts. Shares the admission rule with
    /// `step`; `out` is cleared even when nothing can start.
    pub fn admit_now(
        &mut self,
        now: f64,
        wall: f64,
        learned: &dyn Fn(&str) -> Demand,
        out: &mut Vec<Id>,
    ) {
        self.admit(now, wall, learned, out);
        self.account_waits(wall, learned);
    }

    /// Why a request is still waiting, given the requests met before it in admission order
    /// (`line`): what its client is told, and what its wait is charged to.
    #[allow(clippy::too_many_arguments)]
    fn explain(
        &self,
        line: &mut Explainer,
        reserved: u64,
        wall: f64,
        measuring: bool,
        need: u64,
        since: f64,
        runtime_ms: Option<u64>,
    ) -> WaitReason {
        let behind = line.head_seen;
        line.head_seen |= !measuring;
        let over_cap = self.cap.is_some() && !self.fits_memory(need, reserved);
        if measuring {
            WaitReason::Measuring
        } else if behind && !self.tight && !self.frozen && over_cap {
            // Only the head sends changing byte counters to its waiting client.
            WaitReason::Capacity
        } else if behind && line.protected {
            WaitReason::Protected
        } else if behind {
            WaitReason::Behind
        } else if self.tight {
            WaitReason::Tight
        } else if self.frozen {
            WaitReason::Frozen
        } else if over_cap {
            line.protected = protects_start(wall - since, runtime_ms);
            WaitReason::Cap {
                used: self.used,
                reserved,
                cap: self.cap.unwrap_or(0),
            }
        } else {
            WaitReason::Unspecified
        }
    }

    /// Charges each waiting request's time since the last decision to the reason that
    /// decision gave it, and records the reason this one gives. Allocates only when the
    /// queue is longer than it has been.
    fn account_waits(&mut self, wall: f64, learned: &dyn Fn(&str) -> Demand) {
        if self.waiting.is_empty() {
            return;
        }
        let reserved = self.reserved();
        let mut order = std::mem::take(&mut self.order);
        order.clear();
        for (at, job) in self.waiting.iter().enumerate() {
            let estimate = self.estimate(job, learned);
            order.push((
                at,
                estimate.need,
                estimate.measuring,
                estimate.demand.runtime_ms,
            ));
        }
        let waiting = &self.waiting;
        order.sort_unstable_by(|a, b| {
            let (x, y) = (&waiting[a.0], &waiting[b.0]);
            waiting_priority_cmp(
                (x.class, x.since, a.3, x.id),
                (y.class, y.since, b.3, y.id),
                wall,
            )
        });
        let mut line = Explainer::default();
        for &(at, need, measuring, runtime_ms) in &order {
            let since = self.waiting[at].since;
            let reason = self.explain(
                &mut line, reserved, wall, measuring, need, since, runtime_ms,
            );
            self.waiting[at].account(wall, reason, need);
        }
        self.order = order;
    }

    fn admit(&mut self, now: f64, wall: f64, learned: &dyn Fn(&str) -> Demand, out: &mut Vec<Id>) {
        out.clear();
        self.now = now;
        self.wall = wall;
        if self.cap.is_none()
            || self
                .running
                .iter()
                .any(|job| job.exclusive.is_some() || (job.resumed && self.exclusive(job.need)))
        {
            return;
        }
        let mut reserved = self.reserved();
        while let Some((head_at, estimate)) = self.next_for_admission(wall, learned) {
            let head = &self.waiting[head_at];
            self.exclusive_turn = self
                .exclusive_turn
                .filter(|(id, _)| *id == head.id)
                .or_else(|| self.exclusive(estimate.need).then_some((head.id, now)));
            if self.freeze_pressure || self.frozen {
                break;
            }
            let exclusive = match self.exclusive_turn {
                Some((_, since)) if !self.tight || self.running.is_empty() => {
                    let Some(rule) = self.exclusive_admission(estimate.need, reserved, since)
                    else {
                        break;
                    };
                    Some(rule)
                }
                _ => None,
            };
            let fits = |need| self.fits_memory(need, reserved);
            let head_fits =
                (!self.tight || self.below_freeze_minimum(estimate)) && fits(estimate.need);
            let (at, estimate, backfill_for, probing) =
                if self.running.is_empty() || exclusive.is_some() || head_fits {
                    (head_at, estimate, None, false)
                } else {
                    // Protect a critical-path head (longest learned runtime in its class)
                    // with EASY backfill immediately; heads without a learned runtime allow
                    // opportunistic backfills for the first HEAD_PRIORITY_WAIT_SECONDS.
                    let protected = protects_start(wall - head.since, estimate.demand.runtime_ms);
                    let start = if self.tight || !protected {
                        None
                    } else {
                        self.earliest_start(head.id, estimate.need)
                    };
                    // One aged job with no profile may use spare room alongside the head.
                    // A borrowed heavy estimate capped at the same default is still known.
                    let probe_available = start.is_some()
                        && now - self.sample_time <= FRESH_SAMPLE_SECONDS
                        && !self.running.iter().any(|job| job.probing);
                    let Some(backfill) = self
                        .waiting
                        .iter()
                        .enumerate()
                        .filter(|&(at, _)| at != head_at)
                        .filter_map(|(at, job)| {
                            let candidate = self.estimate(job, learned);
                            if candidate.measuring
                                || self.exclusive(candidate.need)
                                || !fits(candidate.need)
                            {
                                return None;
                            }
                            let probing = probe_available
                                && !candidate.demand.has_profile()
                                && wall - job.since >= HEAD_PRIORITY_WAIT_SECONDS;
                            let can_backfill = if self.tight {
                                // A large head has no start time while tight. Small jobs may
                                // still use capacity available under the cap.
                                self.below_freeze_minimum(candidate)
                            } else if !protected {
                                true
                            } else if let Some((start, reserved_at_start)) = start {
                                candidate
                                    .demand
                                    .runtime_ms
                                    .is_some_and(|ms| backfill_end(now, ms) <= start)
                                    || (!candidate.cold || probing)
                                        && self.fits_memory(
                                            estimate.need.saturating_add(candidate.need),
                                            reserved_at_start,
                                        )
                            } else {
                                self.fits_spare(head.id, estimate.need, candidate)
                            };
                            can_backfill.then_some((at, job, candidate, probing))
                        })
                        .min_by(|(_, a, ae, _), (_, b, be, _)| {
                            waiting_priority_cmp(
                                (a.class, a.since, ae.demand.runtime_ms, a.id),
                                (b.class, b.since, be.demand.runtime_ms, b.id),
                                wall,
                            )
                        })
                        .map(|(at, _, candidate, probing)| (at, candidate, Some(head.id), probing))
                    else {
                        break;
                    };
                    backfill
                };
            let job = self.run(at, estimate, wall, now);
            job.exclusive = exclusive;
            job.backfill_for = backfill_for;
            job.probing = probing;
            out.push(job.id);
            reserved = reserved.saturating_add(job.need);
            if exclusive.is_some() {
                self.exclusive_turn = None;
                break;
            }
        }
    }

    /// Moves the waiting request at `at` to the running jobs, admitted at `wall` (engine time
    /// `now`) with the reservation `estimate` gives it.
    fn run(&mut self, at: usize, estimate: Estimate, wall: f64, now: f64) -> &mut Running {
        let Estimate {
            need, demand, cold, ..
        } = estimate;
        let mut w = self.waiting.remove(at);
        w.account(wall, WaitReason::Unspecified, 0);
        if self.running.is_empty() {
            for job in &mut self.waiting {
                job.stalled = false;
            }
        }
        self.running.push(Running {
            id: w.id,
            session: w.session,
            label: w.label,
            signature: w.signature,
            since: wall,
            admitted: now,
            waited: (wall - w.since).max(0.0),
            wait: w.wait,
            need,
            cold,
            exclusive: None,
            resumed: false,
            backfill_for: None,
            probing: false,
            runtime_ms: demand.runtime_ms,
            pgid: None,
            leader_start_us: 0,
            peak: 0,
            stopped: false,
            // Room for the baseline and a full window of one-second live samples.
            footprints: VecDeque::with_capacity(32),
            plateau_peak: None,
            decayed_charge: None,
            decay_ref: None,
        });
        let last = self.running.len() - 1;
        &mut self.running[last]
    }

    /// The waiting request `id` is a command an earlier daemon admitted, still running as the
    /// group `pgid` whose leader started at `leader_start_us`: it runs again from then, with the
    /// reservation it would be given now, whatever the queue holds. `wall` and `now` are the
    /// wall-clock and engine times of the call. If it was admitted here meanwhile, it just names
    /// its group. False if `id` is neither waiting nor running.
    pub(crate) fn resume(
        &mut self,
        id: Id,
        pgid: i32,
        leader_start_us: u64,
        wall: f64,
        now: f64,
        learned: &dyn Fn(&str) -> Demand,
    ) -> bool {
        let Some(at) = self.waiting.iter().position(|w| w.id == id) else {
            return self.started(id, pgid, leader_start_us);
        };
        if self.exclusive_turn.is_some_and(|(head, _)| head == id) {
            self.exclusive_turn = None;
        }
        let estimate = self.estimate(&self.waiting[at], learned);
        let since = (leader_start_us as f64 / 1e6).min(wall);
        let job = self.run(at, estimate, since, now - (wall - since));
        job.resumed = true;
        // Reconnection cannot tell us whether a job was the previous daemon's probe.
        job.probing = !estimate.demand.has_profile();
        job.pgid = Some(pgid);
        job.leader_start_us = leader_start_us;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 100 GiB, so that a level of `100 - n` is `n` GiB in use.
    const RAM: u64 = 100 * GIB;

    /// A reading at `level` (percent available), tight as the engine counts it.
    fn at(time: f64, level: i32) -> Sample {
        Sample {
            time,
            wall: 1.7e9 + time,
            ram: RAM,
            level,
            occupancy: 0.0,
            tight: level <= Policy::default().tight_level,
            frozen: false,
            vm: None,
        }
    }

    /// A kernel pressure warning at the given memory level.
    fn warned(time: f64, level: i32) -> Sample {
        Sample {
            tight: true,
            ..at(time, level)
        }
    }

    /// 20 GiB in use.
    fn calm(time: f64) -> Sample {
        at(time, 80)
    }

    fn memory(bytes: Option<u64>) -> Demand {
        Demand {
            bytes: bytes.or(Some(10 * GIB / 11)),
            runtime_ms: None,
            borrowed: false,
        }
    }

    /// The exact unmargined peak whose `with_margin` equals `target` (within 1 byte).
    fn peak_for_reservation(target: u64) -> u64 {
        target * 10 / 11
    }

    fn unknown(_: &str) -> Demand {
        memory(None)
    }

    /// Asks for a command named `name` for `session`; its signature is its name.
    fn ask(q: &mut Scheduler, session: i32, name: &str) -> Id {
        ask_at(q, session, name, 0.0)
    }

    fn ask_at(q: &mut Scheduler, session: i32, name: &str, wall: f64) -> Id {
        q.enqueue(
            session,
            name.into(),
            name.into(),
            RequestClass::Default,
            wall,
        )
    }

    fn ask_ci_at(q: &mut Scheduler, session: i32, name: &str, wall: f64) -> Id {
        q.enqueue(session, name.into(), name.into(), RequestClass::Ci, wall)
    }

    fn names(q: &Scheduler) -> Vec<&str> {
        q.running().iter().map(|r| r.label.as_str()).collect()
    }

    /// Existing single-admission scenarios also check that no extra request starts.
    fn step(q: &mut Scheduler, s: &Sample, learned: &dyn Fn(&str) -> Demand) -> Option<Id> {
        let mut out = Vec::new();
        q.step(s, learned, &mut out);
        assert!(out.len() <= 1, "unexpected extra admissions: {out:?}");
        out.first().copied()
    }

    /// Readings every second from `from` to `to` inclusive at `level`; the last result.
    fn run(
        q: &mut Scheduler,
        from: u32,
        to: u32,
        level: i32,
        learned: &dyn Fn(&str) -> Demand,
    ) -> Option<Id> {
        (from..=to)
            .map(|t| step(q, &at(f64::from(t), level), learned))
            .last()
            .flatten()
    }

    #[test]
    fn a_command_is_admitted_when_there_is_room() {
        let mut q = Scheduler::new();
        let a = ask(&mut q, 1, "a");
        assert_eq!(step(&mut q, &calm(0.0), &unknown), Some(a));
        assert_eq!(names(&q), ["a"]);
        assert!(q.waiting().is_empty());
        assert_eq!(q.cap(), Some(60 * GIB), "the cap starts at the tight line");
        assert_eq!(
            q.running()[0].need,
            with_margin(10 * GIB / 11),
            "and a stranger is expected to need ~1 GiB"
        );
    }

    /// An oversized head never starts beside other work once their reservations together
    /// would pass the tight line, however long it has waited: it starts alone.
    #[test]
    fn oversized_memory_head_waits_to_run_alone_when_reservations_pass_the_tight_line() {
        let learned = |name: &str| {
            memory(Some(match name {
                "head" => 58 * GIB,
                "watch" => 20 * GIB,
                _ => GIB,
            }))
        };
        let mut q = Scheduler::new();
        let watch = ask(&mut q, 1, "watch");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(watch));
        assert!(q.started(watch, 123, 7));
        let wall = calm(1.0).wall;
        let head = ask_at(&mut q, 2, "head", wall);
        let small = ask_at(&mut q, 3, "small", wall);
        q.observe(watch, 2 * GIB, 1.0);
        assert_eq!(
            step(&mut q, &at(1.0, 88), &learned),
            None,
            "10 + 25 + 72.5 exceeds the 60 GiB ceiling"
        );
        assert_eq!(
            q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
            [head, small]
        );
        q.observe(watch, 2 * GIB, 600.0);
        assert_eq!(
            step(&mut q, &at(600.0, 88), &learned),
            None,
            "one second before the timeout"
        );
        q.admit_now(603.0, 603.0, &learned, &mut Vec::new());
        assert_eq!(
            q.waiting()[0].id,
            head,
            "a stale reading cannot use the timeout"
        );
        assert_eq!(
            step(&mut q, &at(604.0, 35), &learned),
            None,
            "tight memory still blocks admission"
        );
        let frozen = Sample {
            frozen: true,
            ..calm(605.0)
        };
        assert_eq!(
            step(&mut q, &frozen, &learned),
            None,
            "a frozen job still blocks admission"
        );
        q.observe(watch, 2 * GIB, 606.0);
        assert_eq!(
            step(&mut q, &calm(606.0), &learned),
            None,
            "25 + 72.5 of our own reservations would pass the 57.6 GiB tight line"
        );
        q.release(watch);
        assert_eq!(
            step(&mut q, &calm(606.5), &learned),
            Some(head),
            "alone once the incumbent ends"
        );
        assert_eq!(q.running()[0].exclusive, Some(ExclusiveAdmission::Alone));
        assert_eq!(
            step(&mut q, &calm(607.0), &learned),
            None,
            "the younger request waits through the exclusive run"
        );
        q.release(head);
        assert_eq!(
            step(&mut q, &at(612.0, 90), &learned),
            Some(small),
            "the younger request starts once it fits the cap learned under pressure"
        );
    }

    #[test]
    fn review4_oversized_memory_head_can_start_early_when_reservations_fit() {
        let learned = |name: &str| memory(Some(if name == "head" { 44 } else { 2 } * GIB));
        let mut q = Scheduler::new();
        let watch = ask(&mut q, 1, "watch");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(watch));
        assert!(q.started(watch, 123, 7));
        step(&mut q, &warned(1.0, 80), &learned);
        let head = ask(&mut q, 2, "head");
        q.observe(watch, 2 * GIB, 2.0);
        assert_eq!(
            step(&mut q, &at(2.0, 96), &learned),
            Some(head),
            "2 + 2.5 + 55 fits under the 60 GiB ceiling"
        );
        assert_eq!(
            q.running()[1].exclusive,
            Some(ExclusiveAdmission::Reservations)
        );
    }

    #[test]
    fn review4_cold_jobs_start_together_and_reserve_their_observed_peak() {
        let mut q = Scheduler::new();
        let cold = |_: &str| Demand::default();
        let first = ask(&mut q, 1, "cold-a");
        let second = ask(&mut q, 2, "cold-b");
        let mut out = Vec::new();
        q.step(&calm(0.0), &cold, &mut out);
        assert_eq!(out, [first, second], "both cold defaults fit the cap");
        let default = 60 * GIB / 8;
        assert_eq!(q.reserved(), 2 * default);
        q.observe(first, 8 * GIB, 1.0);
        assert_eq!(q.reserved(), with_margin(8 * GIB) + default);
    }

    #[test]
    fn a_cold_sibling_waits_through_two_minutes_of_peak_growth() {
        let mut q = Scheduler::new();
        let learned = |_: &str| Demand::default();
        let first = ask(&mut q, 1, "build");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(first));
        let sibling = ask(&mut q, 2, "build");

        for t in 1..=120_u32 {
            let time = f64::from(t);
            q.observe(first, u64::from(t) * (GIB / 4), time);
            assert_eq!(step(&mut q, &at(time, 60), &learned), None, "at {t} s");
        }
        let mut view = Snapshot::default();
        q.snapshot(&learned, &mut view);
        assert_eq!(view.waiting[0].id, sibling);
        assert_eq!(view.waiting[0].reason, WaitReason::Measuring);
    }

    #[test]
    fn a_cold_sibling_starts_after_thirty_seconds_of_stable_peak() {
        let mut q = Scheduler::new();
        let learned = |_: &str| Demand::default();
        let sample = |time| Sample {
            ram: 2 * RAM,
            ..calm(time)
        };
        let first = ask(&mut q, 1, "watch");
        assert_eq!(step(&mut q, &sample(0.0), &learned), Some(first));
        let sibling = ask(&mut q, 2, "watch");
        let peak = 16 * GIB;

        for t in 1..40 {
            let time = f64::from(t);
            q.observe(first, if t == 10 { peak } else { 2 * GIB }, time);
            assert_eq!(step(&mut q, &sample(time), &learned), None, "at {t} s");
        }

        let mut out = Vec::new();
        q.admit_now(40.0, 40.0, &learned, &mut out);
        assert!(
            out.is_empty(),
            "socket time alone does not complete measurement"
        );

        q.observe(first, 2 * GIB, 40.0);
        assert_eq!(
            step(&mut q, &sample(40.0), &learned),
            Some(sibling),
            "the first run's peak has been stable for 30 s"
        );
        assert_eq!(
            q.running()[1].need,
            with_margin(16 * GIB),
            "110% of the 16 GiB peak"
        );

        let third = ask(&mut q, 3, "watch");
        q.observe(first, peak + peak / 20, 41.0);
        q.observe(sibling, 18 * GIB, 41.0);
        assert_eq!(step(&mut q, &sample(41.0), &learned), Some(third));
        assert_eq!(
            q.running()[1].reservation(q.sample_time()),
            with_margin(18 * GIB)
        );
        assert_eq!(
            q.running()[2].need,
            with_margin(18 * GIB),
            "110% of the largest peak, even when it belongs to a newer sibling"
        );
    }

    /// A frozen instance's flat footprint is not a plateau: after the brake resumes it, the
    /// sibling waits for 30 s of running readings.
    #[test]
    fn a_frozen_instance_does_not_release_its_cold_sibling() {
        let mut q = Scheduler::new();
        let learned = |_: &str| Demand::default();
        let sample = |time| Sample {
            ram: 2 * RAM,
            ..calm(time)
        };
        let first = ask(&mut q, 1, "huge");
        assert_eq!(step(&mut q, &sample(0.0), &learned), Some(first));
        let sibling = ask(&mut q, 2, "huge");

        for t in 1..=10_u32 {
            q.observe(first, u64::from(t) * 2 * GIB, f64::from(t));
            assert_eq!(step(&mut q, &sample(f64::from(t)), &learned), None);
        }
        // Frozen at 20 GiB for 40 s: every reading is flat, and stopped.
        for t in 11..=50_u32 {
            q.observe(first, 20 * GIB, f64::from(t));
            q.restart_plateau(first);
            assert_eq!(
                step(&mut q, &sample(f64::from(t)), &learned),
                None,
                "frozen at {t} s"
            );
        }
        let mut view = Snapshot::default();
        q.snapshot(&learned, &mut view);
        assert!(view.running[0].stopped);
        assert!(view.waiting[0].cold);
        // Resumed and flat: 30 s of running readings are needed.
        for t in 51..80_u32 {
            q.observe(first, 20 * GIB, f64::from(t));
            assert_eq!(
                step(&mut q, &sample(f64::from(t)), &learned),
                None,
                "resumed for {} s",
                t - 50
            );
        }
        q.observe(first, 20 * GIB, 80.0);
        assert_eq!(step(&mut q, &sample(80.0), &learned), Some(sibling));
        q.snapshot(&learned, &mut view);
        assert!(!view.running[0].stopped);
    }

    #[test]
    fn backfill_skips_a_cold_sibling_and_starts_another_signature() {
        let mut q = Scheduler::new();
        let learned = |signature: &str| match signature {
            "incumbent" | "head" => memory(Some(19 * GIB)),
            _ => Demand::default(),
        };
        let first = ask(&mut q, 1, "cold-a");
        let incumbent = ask(&mut q, 2, "incumbent");
        let mut out = Vec::new();
        q.step(&calm(0.0), &learned, &mut out);
        assert_eq!(out, [first, incumbent]);

        let wall = calm(1.0).wall;
        let head = ask_at(&mut q, 3, "head", wall);
        let sibling = ask_at(&mut q, 1, "cold-a", wall);
        let other = ask_at(&mut q, 4, "cold-b", wall);
        // Either cold request fits now and beside the head after the incumbent exits.
        q.step(&calm(1.0), &learned, &mut out);
        assert_eq!(out, [other]);
        assert_eq!(q.waiting()[0].id, head);
        assert_eq!(q.waiting()[1].id, sibling);
    }

    #[test]
    fn labeled_jobs_share_command_history_only_within_their_repository() {
        let argv = ["bun".into(), "run".into(), "check".into()];
        let first = crate::wire::signature(&argv, Some("repo-x: first"));
        let repeated = crate::wire::signature(&argv, Some("repo-x: repeat"));
        let unscoped = crate::wire::signature(&argv, Some("scratch check"));
        let sanitized = crate::wire::signature(&argv, Some("café: first"));
        let mut sizes = crate::sizes::Sizes::default();
        sizes.record(&first, 2 * GIB);
        sizes.record(&repeated, GIB);
        sizes.record(&unscoped, 3 * GIB);
        sizes.record(&sanitized, 2 * GIB);
        assert_eq!(
            sizes.len(),
            5,
            "four labeled profiles and one shared profile"
        );
        let learned = |signature: &str| sizes.demand(signature);

        for (label, expected) in [
            (Some("repo-x: new"), Some(with_margin(2 * GIB))),
            (Some("repo-x: repeat"), Some(with_margin(GIB))),
            (Some("repo-y: new"), None),
            (Some("scratch check"), Some(with_margin(3 * GIB))),
            (Some("other scratch check"), None),
            (Some("cafè: new"), None),
            (None, None),
        ] {
            let mut q = Scheduler::new();
            let signature = crate::wire::signature(&argv, label);
            let id = q.enqueue(
                1,
                label.unwrap_or("bun run check").into(),
                signature,
                RequestClass::Default,
                0.0,
            );
            assert_eq!(step(&mut q, &calm(0.0), &learned), Some(id));
            if let Some(reserved) = expected {
                assert_eq!(q.reserved(), reserved, "{label:?}");
            } else {
                assert!(q.running()[0].cold, "{label:?}");
            }
        }

        let bare = crate::wire::signature(&argv, None);
        sizes.record(&bare, 6 * GIB);
        let mut q = Scheduler::new();
        let id = q.enqueue(1, bare.clone(), bare, RequestClass::Default, 0.0);
        assert_eq!(step(&mut q, &calm(0.0), &|key| sizes.demand(key)), Some(id));
        assert_eq!(q.reserved(), with_margin(6 * GIB));
    }

    #[test]
    fn a_new_label_is_never_held_to_a_larger_shared_peak_than_the_cold_default() {
        let argv = ["cargo".into(), "test".into()];
        let suite = crate::wire::signature(&argv, Some("repo: full suite"));
        let check = crate::wire::signature(&argv, Some("repo: small check"));
        let mut sizes = crate::sizes::Sizes::default();
        sizes.record(&suite, 20 * GIB);
        let learned = |signature: &str| sizes.demand(signature);
        let cold_default = 60 * GIB / 8;

        let mut q = Scheduler::new();
        let id = q.enqueue(
            1,
            "repo: small check".into(),
            check,
            RequestClass::Default,
            0.0,
        );
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(id));
        assert_eq!(q.reserved(), cold_default);
        assert!(q.running()[0].cold, "the brake ranks it as a cold guess");

        let mut q = Scheduler::new();
        let id = q.enqueue(
            1,
            "repo: full suite".into(),
            suite,
            RequestClass::Default,
            0.0,
        );
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(id));
        assert_eq!(q.reserved(), with_margin(20 * GIB), "its own peak plus 10%");
        assert!(!q.running()[0].cold);
    }

    /// At 48 GiB background plus ~1 GiB reserved, another 11+ GiB reaches the cap and waits.
    #[test]
    fn a_command_waits_when_background_plus_reservations_reaches_the_cap() {
        let learned = |s: &str| {
            memory(match s {
                "edge" => Some(10 * GIB + 1),
                "fits" => Some(9 * GIB),
                _ => None,
            })
        };
        let mut q = Scheduler::new();
        let first = ask(&mut q, 1, "first");
        assert!(step(&mut q, &calm(0.0), &learned).is_some());
        q.observe(first, GIB, 0.0);
        run(&mut q, 1, 10, 52, &learned);
        assert_eq!(q.used(), 48 * GIB);

        let edge = ask(&mut q, 2, "edge");
        assert_eq!(run(&mut q, 11, 20, 52, &learned), None);
        assert_eq!(q.waiting().len(), 1, "48 + 1 + 11 reaches 60");

        q.release(edge);
        let fits = ask(&mut q, 2, "fits");
        assert_eq!(
            step(&mut q, &at(21.0, 52), &learned),
            Some(fits),
            "48 + 1 + 9.9 is under 60"
        );
    }

    #[test]
    fn nothing_is_admitted_while_freeze_pressure_is_active_or_a_job_is_frozen() {
        let mut q = Scheduler::new();
        let small = |_: &str| memory(Some(GIB / 5));
        let a = ask(&mut q, 1, "small");
        let pressure = Sample {
            tight: true,
            occupancy: Policy::default().freeze_occupancy,
            ..calm(0.0)
        };
        assert_eq!(step(&mut q, &pressure, &small), None, "freeze pressure");
        let frozen = Sample {
            frozen: true,
            ..calm(1.0)
        };
        assert_eq!(step(&mut q, &frozen, &small), None, "frozen");
        assert_eq!(
            step(&mut q, &at(2.0, 35), &small),
            Some(a),
            "below the freeze tier and thawed"
        );
    }

    /// The memory in use is the average of the last 5 s, not the last reading: one calm
    /// reading after a long busy spell does not let a big command in, five do.
    #[test]
    fn the_memory_in_use_is_averaged_over_five_seconds() {
        let big = |s: &str| memory((s == "big").then_some(16 * GIB));
        let mut q = Scheduler::new();
        ask(&mut q, 1, "first");
        assert!(step(&mut q, &calm(0.0), &big).is_some());
        run(&mut q, 1, 10, 50, &big); // 50 GiB in use
        let id = ask(&mut q, 2, "big");
        // 20 GiB in use now, but the average is 44, and 44 + 1 + 20 does not fit under 60.
        assert_eq!(step(&mut q, &at(11.0, 80), &big), None);
        assert_eq!(q.used(), 44 * GIB);
        // Two readings: (3 x 50 + 2 x 20) / 5 = 38 GiB, and 38 + 1 + 20 fits.
        assert_eq!(step(&mut q, &at(12.0, 80), &big), Some(id));
        assert_eq!(q.used(), 38 * GIB);
    }

    #[test]
    fn two_strangers_that_fit_start_in_the_same_step() {
        let mut q = Scheduler::new();
        let (a, b) = (ask(&mut q, 1, "a"), ask(&mut q, 2, "b"));
        let mut out = Vec::new();
        q.step(&calm(0.0), &unknown, &mut out);
        assert_eq!(out, [a, b]);
        assert_eq!(names(&q), ["a", "b"]);
        assert!(
            q.running()
                .iter()
                .all(|r| r.need == with_margin(10 * GIB / 11) && r.admitted == 0.0)
        );
    }

    #[test]
    fn the_entire_memory_commitment_remains_when_footprint_falls_or_is_missing() {
        let mut q = Scheduler::new();
        let need = |_: &str| memory(Some(14 * GIB));
        let ids: Vec<_> = (1..=3).map(|s| ask(&mut q, s, "build")).collect();
        let mut out = Vec::new();
        q.step(&calm(0.0), &need, &mut out);
        assert_eq!(out, ids[..2]);
        for t in 30..=40 {
            let time = f64::from(t);
            for &id in &ids[..2] {
                q.observe(id, 20 * GIB, time);
            }
            // 59 GiB measured, 40 attributable to admitted jobs: 19 background.
            q.step(&at(time, 41), &need, &mut out);
            assert!(out.is_empty());
        }
        assert_eq!(q.used(), 19 * GIB);
        for t in 41..=50 {
            let time = f64::from(t);
            q.observe(ids[0], GIB, time);
            q.step(&calm(time), &need, &mut out);
            assert!(out.is_empty());
        }
        assert_eq!(q.reserved(), 2 * with_margin(20 * GIB));
        let mut view = Snapshot::default();
        q.snapshot(&need, &mut view);
        assert_eq!(view.running[0].current, Some(GIB));
        assert_eq!(view.running[1].current, None, "last reading is stale");
        assert_eq!(view.running[0].need, with_margin(20 * GIB));
        assert!(!view.waiting[0].cold);
        q.release(ids[0]);
        assert_eq!(step(&mut q, &calm(51.0), &need), Some(ids[2]));
    }

    #[test]
    fn reservation_grows_with_the_peak_even_after_current_use_falls() {
        let mut q = Scheduler::new();
        let id = ask(&mut q, 1, "build");
        step(&mut q, &calm(0.0), &unknown);
        assert_eq!(q.reserved(), with_margin(10 * GIB / 11));
        q.observe(id, 2 * GIB, 1.0);
        q.observe(id, 0, 2.0);
        assert_eq!(q.reserved(), with_margin(2 * GIB));
        q.release(id);
        assert_eq!(q.reserved(), 0);
    }

    #[test]
    fn lint_starts_once_all_three_database_lanes_have_plateaued() {
        // Reconstruct the 15:40 gate at its recorded 57.6 GiB cap. The calm samples
        // lack per-job footprints, so model three 15 GiB reservations, a steady
        // memory level, and a lint estimate that fits only with all lanes discounted.
        let mut q = Scheduler::new();
        let learned = |name: &str| match name {
            "lint" => memory(Some(52 * GIB / 5)),
            _ => memory(Some(12 * GIB)),
        };
        let reading = |time, level| Sample {
            ram: 96 * GIB,
            ..at(time, level)
        };
        let lanes = [
            ask(&mut q, 1, "database api"),
            ask(&mut q, 2, "database jobs"),
            ask(&mut q, 3, "database web"),
        ];
        let mut out = Vec::new();
        q.step(&reading(0.0, 90), &learned, &mut out);
        assert_eq!(out, lanes);

        let lint = ask_at(&mut q, 4, "lint", reading(1.0, 59).wall);
        let peak = 27 * GIB / 4;
        for t in 1..=41 {
            let time = f64::from(t);
            q.observe(lanes[0], peak, time);
            q.observe(lanes[1], peak, time);
            q.observe(lanes[2], if t < 11 { 6 * GIB } else { peak }, time);
            q.step(&reading(time, 59), &learned, &mut out);
            if t < 41 {
                assert!(
                    out.is_empty(),
                    "a lane is still growing or settling at {t} s"
                );
            }
        }
        // 19.11 GiB background + 3 × 8.4375 GiB plateau charges + 13 GiB lint
        // fits the 57.6 GiB cap. Replacing even one charge with 15 GiB does not.
        assert_eq!(out, [lint], "all three lanes have a 30 s peak plateau");
    }

    /// A command taken back from an earlier daemon before the first sample, when there is no
    /// cap yet, needs more than the cap: the earlier daemon ran it alone, so nothing starts
    /// beside it, even once its peak has plateaued and its charge alone would leave room.
    #[test]
    fn a_resumed_job_over_the_cap_holds_new_work_after_its_peak_plateaus() {
        let mut q = Scheduler::new();
        let learned = |name: &str| match name {
            "alpha" => memory(Some(80 * GIB)),
            _ => memory(Some(GIB)),
        };
        let wall = calm(0.0).wall;
        let alpha = ask_at(&mut q, 1, "alpha", wall);
        let leader_start_us = ((wall - 120.0) * 1e6) as u64;
        assert!(q.resume(alpha, 4242, leader_start_us, wall, 0.0, &learned));
        let beta = ask_at(&mut q, 2, "beta", wall);
        for t in 0..=90 {
            let time = f64::from(t);
            q.observe(alpha, 16 * GIB, time);
            assert_eq!(
                step(&mut q, &calm(time), &learned),
                None,
                "beta started beside the resumed job at {t} s"
            );
        }
        assert!(
            q.reserved() < q.cap().unwrap() / 2,
            "the plateau discount applies, so only the resumed job holds beta back"
        );
        q.release(alpha);
        assert_eq!(step(&mut q, &calm(91.0), &learned), Some(beta));
    }

    #[test]
    fn renewed_growth_restores_the_full_reservation_until_a_new_plateau() {
        let mut q = Scheduler::new();
        let learned = |name: &str| match name {
            "build" => memory(Some(24 * GIB)),
            _ => memory(Some(16 * GIB)),
        };
        let build = ask(&mut q, 1, "build");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(build));
        for t in 1..=31 {
            let time = f64::from(t);
            q.observe(build, 10 * GIB, time);
            assert_eq!(step(&mut q, &at(time, 70), &learned), None);
        }

        q.observe(build, 10 * GIB + GIB / 4, 32.0);
        let lint = ask(&mut q, 2, "lint");
        assert_eq!(step(&mut q, &at(32.0, 70), &learned), Some(lint));
        q.release(lint);

        for t in 33..=62 {
            let time = f64::from(t);
            q.observe(build, 10 * GIB + GIB / 4, time);
            assert_eq!(step(&mut q, &at(time, 70), &learned), None);
        }

        // The rolling window now sees less than 5% growth, but the peak has risen
        // 7.5% since the job earned the discount.
        let lint = ask(&mut q, 2, "lint");
        for t in 63..93 {
            let time = f64::from(t);
            q.observe(build, 10 * GIB + 3 * GIB / 4, time);
            assert_eq!(step(&mut q, &at(time, 69), &learned), None, "at {t} s");
        }
        q.observe(build, 10 * GIB + 3 * GIB / 4, 93.0);
        assert_eq!(step(&mut q, &at(93.0, 69), &learned), Some(lint));
        q.release(lint);

        // The broker can lose the footprint while the admission is still running.
        let lint = ask(&mut q, 2, "lint");
        assert_eq!(step(&mut q, &at(94.0, 69), &learned), None);
        q.observe(build, 10 * GIB + 3 * GIB / 4, 95.0);
        assert_eq!(step(&mut q, &at(95.0, 69), &learned), Some(lint));
    }

    #[test]
    fn a_cold_sibling_can_start_when_renewed_growth_revokes_the_discount() {
        let mut q = Scheduler::new();
        let learned = |_: &str| Demand::default();
        let sample = |time| Sample {
            ram: 2 * RAM,
            ..at(time, 85)
        };
        let first = ask(&mut q, 1, "build");
        assert_eq!(step(&mut q, &sample(0.0), &learned), Some(first));
        for t in 1..=62 {
            let time = f64::from(t);
            let bytes = if t <= 31 { 10 * GIB } else { 41 * GIB / 4 };
            q.observe(first, bytes, time);
            step(&mut q, &sample(time), &learned);
        }
        assert_eq!(q.reserved(), with_margin(41 * GIB / 4));

        let sibling = ask(&mut q, 2, "build");
        // 10.75 GiB is above the discount's 10 GiB reference, but only 4.88%
        // above the rolling window's 10.25 GiB baseline.
        q.observe(first, 43 * GIB / 4, 63.0);
        assert_eq!(step(&mut q, &sample(63.0), &learned), Some(sibling));
        assert_eq!(q.running()[0].reservation(q.sample_time()), 15 * GIB);
    }

    #[test]
    fn easy_backfills_only_jobs_finishing_by_start_when_none_fit_beside_the_head() {
        let mut q = Scheduler::new();
        let learned = |s: &str| {
            let (gib, seconds) = match s {
                "watch" => (9, None),
                "blocker" => (18, Some(10)),
                "head" => (27, Some(2)),
                "short" => (2, Some(2)),
                "long" => (2, Some(20)),
                _ => (2, None),
            };
            Demand {
                bytes: Some(gib * GIB),
                runtime_ms: seconds.map(|s| s * 1000),
                borrowed: false,
            }
        };
        ask(&mut q, 1, "watch");
        let blocker = ask(&mut q, 1, "blocker");
        let mut out = Vec::new();
        q.step(&calm(0.0), &learned, &mut out);
        let head = ask(&mut q, 1, "head");
        ask(&mut q, 2, "long");
        ask(&mut q, 3, "unknown");
        for i in [1, 3, 5, 7] {
            let short = ask(&mut q, 4, "short");
            q.step(&calm(f64::from(i)), &learned, &mut out);
            assert_eq!(out, [short]);
            q.release(short);
            assert_eq!(q.waiting()[0].id, head);
        }
        ask(&mut q, 4, "short");
        q.step(&calm(9.0), &learned, &mut out);
        assert!(out.is_empty(), "two seconds would delay the head");
        q.release(blocker);
        q.step(&calm(10.0), &learned, &mut out);
        assert_eq!(out, [head]);
    }

    #[test]
    fn easy_backfills_a_long_job_that_fits_alongside_the_protected_head_at_start() {
        // A CI gate on a 96 GiB Mac (57.6 GiB cap): ordering ends in 45 s while
        // api-parallel and workers keep running. unit (head, waited > 60 s) does not
        // fit now, and api (225 s) will not finish before ordering ends, yet at
        // ordering's completion:
        // 0.96 background + 10.8 + 11.2 + 22.0 (unit) + 12.5 (api) = 57.46 GiB < 57.6 GiB.
        // Without a learned peak, api's size is a placeholder, so it may not use that room.
        for api_learned in [true, false] {
            easy_backfill_beside_the_head_at_start(api_learned);
        }
    }

    fn easy_backfill_beside_the_head_at_start(api_learned: bool) {
        let peak = |tenths_gib: u64| peak_for_reservation(tenths_gib * GIB / 10);
        let learned = |name: &str| {
            let (tenths_gib, seconds) = match name {
                "ordering" => (151, 110),
                "api-parallel" => (108, 300),
                "workers" => (112, 300),
                "unit" => (220, 180),
                "api" if !api_learned => {
                    return Demand {
                        bytes: None,
                        runtime_ms: Some(225_000),
                        borrowed: false,
                    };
                }
                "api" => (125, 225),
                _ => unreachable!(),
            };
            Demand {
                runtime_ms: Some(seconds * 1000),
                ..memory(Some(peak(tenths_gib)))
            }
        };
        let reading = |time| Sample {
            ram: 96 * GIB,
            ..at(time, 99)
        };
        let mut q = Scheduler::new();
        let wall0 = reading(0.0).wall;
        let ordering = ask_ci_at(&mut q, 1, "ordering", wall0);
        let api_parallel = ask_ci_at(&mut q, 2, "api-parallel", wall0);
        let workers = ask_ci_at(&mut q, 3, "workers", wall0);
        let mut out = Vec::new();
        q.step(&reading(0.0), &learned, &mut out);
        assert_eq!(out, [api_parallel, workers, ordering]);
        assert_eq!(q.cap(), Some(96 * GIB * 60 / 100));

        // unit and api arrive in FIFO order; at t = 65 s, unit has waited > 60 s
        // and ordering is expected to finish 45 s later at t = 110 s.
        let unit = ask_ci_at(&mut q, 4, "unit", reading(1.0).wall);
        assert_eq!(step(&mut q, &reading(1.0), &learned), None);
        let api = ask_ci_at(&mut q, 5, "api", reading(65.0).wall);
        assert_eq!(
            step(&mut q, &reading(65.0), &learned),
            api_learned.then_some(api),
            "only a learned api fits now and alongside unit when ordering ends"
        );
        assert_eq!(q.waiting()[0].id, unit);

        q.release(ordering);
        let mut out = Vec::new();
        q.step(&reading(110.0), &learned, &mut out);
        let expected = if api_learned {
            vec![unit]
        } else {
            vec![unit, api]
        };
        assert_eq!(
            out, expected,
            "unit starts on time without delay once ordering ends"
        );
    }

    #[test]
    fn easy_backfill_rejects_a_long_job_that_exceeds_the_cap_alongside_the_head_at_start() {
        let peak = |tenths_gib: u64| peak_for_reservation(tenths_gib * GIB / 10);
        let learned = |name: &str| {
            let (tenths_gib, seconds) = match name {
                "ordering" => (151, 110),
                "api-parallel" => (108, 300),
                "workers" => (112, 300),
                "unit" => (220, 180),
                // 0.96 background + 10.8 + 11.2 + 22.0 + 13.0 = 57.96 GiB >= 57.6 GiB cap
                // (while 0.96 + 37.1 + 13.0 = 51.06 GiB fits now).
                "heavy-api" => (130, 225),
                _ => unreachable!(),
            };
            Demand {
                runtime_ms: Some(seconds * 1000),
                ..memory(Some(peak(tenths_gib)))
            }
        };
        let reading = |time| Sample {
            ram: 96 * GIB,
            ..at(time, 99)
        };
        let mut q = Scheduler::new();
        let wall0 = reading(0.0).wall;
        let ordering = ask_ci_at(&mut q, 1, "ordering", wall0);
        let api_parallel = ask_ci_at(&mut q, 2, "api-parallel", wall0);
        let workers = ask_ci_at(&mut q, 3, "workers", wall0);
        let mut out = Vec::new();
        q.step(&reading(0.0), &learned, &mut out);
        assert_eq!(out, [api_parallel, workers, ordering]);

        let unit = ask_ci_at(&mut q, 4, "unit", reading(1.0).wall);
        assert_eq!(step(&mut q, &reading(1.0), &learned), None);
        let heavy = ask_ci_at(&mut q, 5, "heavy-api", reading(65.0).wall);
        assert!(
            q.fits_memory(13 * GIB, q.reserved()),
            "heavy-api fits alongside the currently running jobs"
        );
        assert_eq!(
            step(&mut q, &reading(65.0), &learned),
            None,
            "heavy-api would exceed the cap alongside unit when ordering ends"
        );
        assert_eq!(
            q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
            [unit, heavy]
        );

        q.release(ordering);
        assert_eq!(
            step(&mut q, &reading(110.0), &learned),
            Some(unit),
            "unit starts when ordering ends"
        );
        assert_eq!(
            q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
            [heavy]
        );
    }

    #[test]
    fn an_aged_unknown_can_backfill_alongside_ci_one_at_a_time_on_fresh_readings() {
        let learned = |name: &str| match name {
            "blocker" => Demand {
                runtime_ms: Some(180_000),
                ..memory(Some(18 * GIB))
            },
            "ci" => Demand {
                runtime_ms: Some(300_000),
                ..memory(Some(20 * GIB))
            },
            // A borrowed large peak is capped at the same 7.5 GiB as an unknown.
            "heavy" => Demand {
                borrowed: true,
                ..memory(Some(15 * GIB))
            },
            _ => Demand::default(),
        };
        let mut q = Scheduler::new();
        let wall = calm(0.0).wall;
        let blocker = ask_at(&mut q, 1, "blocker", wall);
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(blocker));
        let ci = ask_ci_at(&mut q, 2, "ci", wall);
        ask_at(&mut q, 3, "heavy", wall);
        let first = ask_at(&mut q, 4, "first", wall);
        let second = ask_at(&mut q, 5, "second", wall);

        assert_eq!(step(&mut q, &calm(57.0), &learned), None, "too young");
        let mut out = Vec::new();
        q.admit_now(60.0, wall + 60.0, &learned, &mut out);
        assert!(out.is_empty(), "stale sample");
        // 32 + 19.8 + 7.5 fits now, but 32 + 22 + 7.5 would delay CI.
        assert_eq!(step(&mut q, &at(63.0, 68), &learned), None);
        // With 20 GiB background both would fit now and later, but only one may probe.
        q.step(&calm(68.0), &learned, &mut out);
        assert_eq!(out, [first]);
        q.observe(first, GIB, 69.0);
        assert_eq!(step(&mut q, &at(69.0, 79), &learned), None);
        q.release(first);
        assert_eq!(step(&mut q, &calm(70.0), &learned), Some(second));
        q.release(blocker);
        q.step(&calm(71.0), &learned, &mut out);
        assert_eq!(out.first(), Some(&ci), "the probe did not delay CI");
    }

    #[test]
    fn easy_backfill_budgets_earlier_backfills_still_running_at_start() {
        // Test both a long first backfill (expected_end > start) and a margin-gap first
        // backfill (expected_end = 105 <= 110, but margined backfill_end = 115 > 110).
        for first_runtime_s in [225_u64, 40] {
            let peak = |tenths_gib: u64| peak_for_reservation(tenths_gib * GIB / 10);
            let learned = |name: &str| {
                let (tenths_gib, seconds) = match name {
                    "ordering" => (151, 110),
                    "api-parallel" => (108, 300),
                    "workers" => (112, 300),
                    "unit" => (220, 180),
                    "first" => (125, first_runtime_s),
                    // 0.96 + 37.1 + 12.5 + 1.0 = 51.56 GiB fits now,
                    // but 0.96 + 10.8 + 11.2 + 22.0 + 12.5 + 1.0 = 58.46 >= 57.6 GiB at start.
                    "second" => (10, first_runtime_s),
                    _ => unreachable!(),
                };
                Demand {
                    runtime_ms: Some(seconds * 1000),
                    ..memory(Some(peak(tenths_gib)))
                }
            };
            let reading = |time| Sample {
                ram: 96 * GIB,
                ..at(time, 99)
            };
            let mut q = Scheduler::new();
            let wall0 = reading(0.0).wall;
            let ordering = ask_ci_at(&mut q, 1, "ordering", wall0);
            let api_parallel = ask_ci_at(&mut q, 2, "api-parallel", wall0);
            let workers = ask_ci_at(&mut q, 3, "workers", wall0);
            let mut out = Vec::new();
            q.step(&reading(0.0), &learned, &mut out);
            assert_eq!(out, [api_parallel, workers, ordering]);

            let unit = ask_ci_at(&mut q, 4, "unit", reading(1.0).wall);
            assert_eq!(step(&mut q, &reading(1.0), &learned), None);
            let first = ask_ci_at(&mut q, 5, "first", reading(65.0).wall);
            let second = ask_ci_at(&mut q, 6, "second", reading(65.0).wall);
            q.step(&reading(65.0), &learned, &mut out);
            assert_eq!(
                out,
                [first],
                "only the first backfill fits alongside unit (first_runtime_s = {first_runtime_s})"
            );
            assert!(
                q.fits_memory(GIB, q.reserved()),
                "second still fits now, so only the reservation at start holds it back"
            );
            assert_eq!(
                q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
                [unit, second]
            );

            // Even if `first` is still running when ordering ends, unit starts on time.
            q.release(ordering);
            assert_eq!(
                step(&mut q, &reading(110.0), &learned),
                Some(unit),
                "unit starts on time alongside the first backfill"
            );
            assert_eq!(
                q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
                [second]
            );
        }
    }

    #[test]
    fn review3_backfill_can_use_spare_capacity_without_an_incumbent_estimate() {
        let mut q = Scheduler::new();
        let learned = |s: &str| Demand {
            bytes: Some(
                match s {
                    "watch" => 28,
                    "head" => 24,
                    _ => 1,
                } * GIB,
            ),
            runtime_ms: None,
            borrowed: false,
        };
        let watch = ask(&mut q, 1, "watch");
        step(&mut q, &calm(0.0), &learned);
        let head = ask(&mut q, 2, "head");
        let small = ask(&mut q, 3, "small");
        // The watch and head cannot coexist even if the watch's charge drops to 17.6 GiB.
        q.observe(watch, 16 * GIB, 1.0);
        assert_eq!(step(&mut q, &at(1.0, 64), &learned), Some(small));
        q.release(watch);
        assert_eq!(step(&mut q, &calm(2.0), &learned), Some(head));
    }

    #[test]
    fn a_backfill_cannot_delay_a_head_that_will_fit_when_an_incumbent_plateaus() {
        let mut q = Scheduler::new();
        let learned = |name: &str| {
            memory(Some(
                GIB * match name {
                    "watch" => 23,
                    "head" => 21,
                    _ => 5,
                },
            ))
        };
        let watch = ask(&mut q, 1, "watch");
        let worker = ask(&mut q, 2, "worker");
        let mut out = Vec::new();
        q.step(&calm(0.0), &learned, &mut out);
        assert_eq!(out, [watch, worker]);

        let tick = |q: &mut Scheduler, time| {
            q.observe(watch, 8 * GIB, time);
            q.observe(worker, 5 * GIB, time);
            step(q, &at(time, 67), &learned)
        };
        for t in 1..30 {
            tick(&mut q, f64::from(t));
        }

        let wall = calm(30.0).wall;
        let head = ask_at(&mut q, 3, "head", wall - 61.0);
        let small = ask_at(&mut q, 4, "small", wall);
        assert_eq!(q.used(), 20 * GIB);
        assert_eq!(q.reserved(), with_margin(23 * GIB) + with_margin(5 * GIB));
        assert_eq!(
            tick(&mut q, 30.0),
            None,
            "a 5.5 GiB backfill fits now but would delay the head"
        );
        assert_eq!(
            tick(&mut q, 31.0),
            Some(head),
            "the head fits once the watch is charged 8.8 GiB"
        );
        assert_eq!(q.waiting()[0].id, small);
    }

    #[test]
    fn a_young_head_allows_fitting_backfills_until_it_has_waited_one_minute() {
        let learned = |name: &str| {
            memory(Some(peak_for_reservation(
                match name {
                    "watch" => 10,
                    "blocker" => 20,
                    "head" => 28,
                    _ => 4,
                } * GIB,
            )))
        };
        let mut q = Scheduler::new();
        let watch = ask(&mut q, 1, "watch");
        let blocker = ask(&mut q, 2, "blocker");
        let mut out = Vec::new();
        q.step(&calm(0.0), &learned, &mut out);
        assert_eq!(out, [watch, blocker]);

        let wall = calm(1.0).wall;
        let head = ask_at(&mut q, 3, "head", wall);
        let first = ask_at(&mut q, 4, "first", wall);
        let second = ask_at(&mut q, 5, "second", wall);
        let third = ask_at(&mut q, 6, "third", wall);
        q.step(&calm(60.0), &learned, &mut out);
        assert_eq!(
            out,
            [first, second],
            "two fit while the head has waited 59 seconds"
        );
        assert!(q.used() + q.reserved() < q.cap().unwrap());
        assert_eq!(
            q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
            [head, third]
        );

        q.release(first);
        q.release(second);
        q.step(&calm(61.0), &learned, &mut out);
        assert!(
            q.fits_memory(4 * GIB, q.reserved()),
            "the third request fits now"
        );
        assert!(
            out.is_empty(),
            "at 60 seconds a backfill must preserve the head's start"
        );

        q.release(blocker);
        q.step(&calm(62.0), &learned, &mut out);
        assert_eq!(out, [head], "the head starts once enough memory frees");
        assert_eq!(q.waiting()[0].id, third);
        assert!(q.used() + q.reserved() < q.cap().unwrap());
    }

    #[test]
    fn a_backfill_cannot_block_a_head_that_could_run_after_a_partial_release() {
        let mut q = Scheduler::new();
        let learned = |name: &str| {
            memory(Some(
                match name {
                    "watch" => 23,
                    "blocker" => 10,
                    "head" => 12,
                    _ => 4,
                } * GIB,
            ))
        };
        ask(&mut q, 1, "watch");
        let blocker = ask(&mut q, 1, "blocker");
        q.step(&calm(0.0), &learned, &mut Vec::new());
        let head = ask(&mut q, 2, "head");
        ask(&mut q, 3, "small");
        assert_eq!(step(&mut q, &calm(1.0), &learned), None);
        q.release(blocker);
        assert_eq!(step(&mut q, &calm(2.0), &learned), Some(head));
    }

    #[test]
    fn arrivals_use_the_last_sample_without_learning_or_probing() {
        let mut q = Scheduler::new();
        let first = ask(&mut q, 1, "first");
        let mut out = vec![999];
        q.admit_now(0.0, 0.0, &unknown, &mut out);
        assert!(out.is_empty(), "no admission before the first sample");
        q.step(&calm(0.0), &unknown, &mut out);
        assert_eq!(out, [first]);
        let second = ask(&mut q, 2, "second");
        q.admit_now(0.1, 0.1, &unknown, &mut out);
        assert_eq!(out, [second], "no sample between request and admission");
        assert_eq!(q.running()[1].admitted, 0.1);
        assert_eq!(
            q.running()[1].wait.to_string(),
            "",
            "an admission on arrival has no wait to explain"
        );
        ask(&mut q, 3, "large");
        let large = |_: &str| memory(Some(60 * GIB));
        q.admit_now(PROBE_AFTER + 1.0, 61.0, &large, &mut out);
        assert!(out.is_empty());
        assert_eq!(q.cap(), Some(60 * GIB), "arrival never probes the cap");
        assert_eq!(q.used(), 20 * GIB);
        assert_eq!(q.history.len, 1, "arrival does not add readings");
        assert_eq!(q.quiet_since, 0.0);
    }

    #[test]
    fn arrivals_obey_the_last_samples_freeze_pressure_and_frozen_conditions() {
        for (tight, frozen) in [(true, false), (false, true)] {
            let mut q = Scheduler::new();
            let mut out = Vec::new();
            q.step(
                &Sample {
                    tight,
                    frozen,
                    occupancy: Policy::default().freeze_occupancy,
                    ..at(0.0, 35)
                },
                &unknown,
                &mut out,
            );
            ask(&mut q, 1, "first");
            ask(&mut q, 2, "second");
            q.admit_now(1.0, 1.0, &unknown, &mut out);
            assert!(out.is_empty());
            assert_eq!(q.waiting().len(), 2);
            q.step(&calm(2.0), &unknown, &mut out);
            assert_eq!(
                out.len(),
                2,
                "the next calm sample clears the stop condition"
            );
        }
    }

    #[test]
    fn the_head_explains_its_wait_and_keeps_its_share() {
        let mut q = Scheduler::new();
        let first = ask(&mut q, 1, "large");
        let head = ask(&mut q, 2, "head");
        let behind = ask(&mut q, 3, "small");
        ask(&mut q, 4, "large");
        let need = |s: &str| {
            memory(Some(match s {
                "large" => 30 * GIB,
                "head" => 31 * GIB,
                _ => 3 * GIB / 2,
            }))
        };
        let mut out = Vec::new();
        q.step(&calm(0.0), &need, &mut out);
        assert_eq!(out, [first], "the small request cannot pass the head");
        let mut view = Snapshot::default();
        q.snapshot(&need, &mut view);
        assert_eq!((view.waiting[0].id, view.waiting[1].id), (head, behind));
        assert_eq!(
            view.waiting[0].reason,
            WaitReason::Cap {
                used: 20 * GIB,
                reserved: with_margin(30 * GIB),
                cap: 60 * GIB,
            }
        );
        assert_eq!(view.waiting[1].reason, WaitReason::Protected);
        assert_eq!(view.waiting[2].reason, WaitReason::Capacity);
        for (tight, frozen, reason) in [
            (true, false, WaitReason::Tight),
            (false, true, WaitReason::Frozen),
        ] {
            q.step(
                &Sample {
                    tight,
                    frozen,
                    ..calm(1.0)
                },
                &need,
                &mut out,
            );
            assert!(out.is_empty());
            q.snapshot(&need, &mut view);
            assert_eq!(view.waiting[0].reason, reason);
            assert_eq!(view.waiting[1].reason, WaitReason::Behind);
        }
    }

    /// Each admitted request carries where its wait went, by the reason its client was given,
    /// and the parts add up to the whole wait: the first in line without room, a request held
    /// for it although it fitted, and one behind it without room either.
    #[test]
    fn an_admission_says_where_its_wait_went() {
        let mut q = Scheduler::new();
        let wall = calm(0.0).wall;
        // CI goes first; then the longest learned runtime, which also makes the head protect
        // its start from the moment it is first.
        let first = ask_ci_at(&mut q, 1, "large", wall);
        let head = ask_at(&mut q, 2, "head", wall);
        let held = ask_at(&mut q, 3, "small", wall);
        let last = ask_at(&mut q, 4, "big", wall);
        let need = |s: &str| match s {
            "large" | "big" => memory(Some(30 * GIB)),
            "head" => Demand {
                runtime_ms: Some(60_000),
                ..memory(Some(31 * GIB))
            },
            _ => memory(Some(3 * GIB / 2)),
        };
        let mut out = Vec::new();
        for t in 0..10 {
            q.step(&calm(f64::from(t)), &need, &mut out);
            assert_eq!(out, if t == 0 { vec![first] } else { vec![] }, "t = {t}");
        }
        q.release(first);
        q.step(&calm(10.0), &need, &mut out);
        assert_eq!(out, [head, held], "the head, then the request it held");

        let wait = |id| q.running().iter().find(|r| r.id == id).unwrap().wait;
        let short = (20 * GIB + with_margin(30 * GIB) + with_margin(31 * GIB)) - 60 * GIB;
        assert_eq!(
            wait(head),
            WaitTimes {
                first_without_room: 10.0,
                most_short: short,
                ..WaitTimes::default()
            }
        );
        assert_eq!(
            wait(head).to_string(),
            "10s first in line without room (short by up to 27.1 GiB)"
        );
        assert_eq!(
            wait(held),
            WaitTimes {
                held_for_first: 10.0,
                ..WaitTimes::default()
            }
        );
        assert_eq!(
            wait(held).to_string(),
            "10s fitted but held for the first request"
        );
        let behind = &q.waiting()[0];
        assert_eq!(behind.id, last);
        assert_eq!(behind.wait.behind_without_room, 10.0);
        assert_eq!(
            behind.reason,
            WaitReason::Cap {
                used: 20 * GIB,
                reserved: with_margin(31 * GIB) + with_margin(3 * GIB / 2),
                cap: 60 * GIB,
            }
        );
    }

    /// A wait made of reasons that each lasted under a second is still explained.
    #[test]
    fn a_wait_of_short_spells_is_still_explained() {
        let mut wait = WaitTimes::default();
        for reason in [WaitReason::Behind, WaitReason::Capacity, WaitReason::Tight] {
            wait.add(reason, 0.7, GIB);
        }
        assert_eq!(
            wait.to_string(),
            "2s under reasons that each lasted under a second"
        );
        wait.add(WaitReason::Behind, 0.5, GIB);
        assert_eq!(
            wait.to_string(),
            "1s behind another request, 1s under reasons that each lasted under a second"
        );
    }

    #[test]
    fn cap_probe_raises_the_cap_below_freeze_occupancy() {
        let mut q = Scheduler::new();
        let need = |_: &str| memory(Some(30 * GIB));
        let mut out = Vec::new();
        q.step(&warned(0.0, 50), &need, &mut out);
        let first = ask(&mut q, 1, "first");
        q.step(&calm(PROBE_AFTER - 1.0), &need, &mut out);
        assert_eq!(out, [first]);
        ask(&mut q, 2, "second");
        let s = Sample {
            occupancy: Policy::default().freeze_occupancy - 0.01,
            ..calm(PROBE_AFTER)
        };
        q.step(&s, &need, &mut out);
        assert!(
            out.is_empty(),
            "20 used + 37.5 reserved + 37.5 needed exceeds even the probe"
        );
        assert_eq!(
            q.cap(),
            Some(55 * GIB),
            "only the reservation holds the head back"
        );
    }

    #[test]
    fn cap_probe_raises_the_cap_when_occupancy_stays_high_but_memory_is_calm() {
        let mut q = Scheduler::new();
        let need = |_: &str| memory(Some(30 * GIB));
        let quiet = |time| Sample {
            occupancy: 0.75,
            ..at(time, 90)
        };
        let first = ask(&mut q, 1, "first");
        assert_eq!(step(&mut q, &warned(0.0, 50), &need), Some(first));
        let head = ask(&mut q, 2, "second");
        assert_eq!(step(&mut q, &quiet(PROBE_AFTER - 1.0), &need), None);
        assert_eq!(q.cap(), Some(50 * GIB));
        assert_eq!(step(&mut q, &quiet(PROBE_AFTER), &need), None);
        assert_eq!(q.waiting()[0].id, head);
        assert_eq!(q.cap(), Some(55 * GIB), "the blocked head triggers a probe");
    }

    #[test]
    fn cap_probe_gives_back_its_increase_under_freeze_pressure() {
        for occupancy in [0.75, Policy::default().freeze_occupancy] {
            let mut q = Scheduler::new();
            // Even after pressure clears, 10 + 42.5 + 42.5 exceeds the exclusive ceiling.
            let need = |_: &str| memory(Some(34 * GIB));
            let reading = |time, level| Sample {
                occupancy,
                ..at(time, level)
            };
            let first = ask(&mut q, 1, "first");
            assert_eq!(step(&mut q, &warned(0.0, 50), &need), Some(first));
            ask(&mut q, 2, "second");
            assert_eq!(run(&mut q, 1, 60, 90, &need), None);
            assert_eq!(q.cap(), Some(55 * GIB), "probed in calm memory");
            assert_eq!(step(&mut q, &reading(61.0, 90), &need), None);
            assert_eq!(q.cap(), Some(55 * GIB), "occupancy alone keeps the probe");

            assert_eq!(step(&mut q, &reading(62.0, 35), &need), None);
            assert_eq!(
                q.cap(),
                Some((14 * 10 + 65) * GIB / 15),
                "tight memory gives back the probe and learns the last 15 s of use"
            );
            for time in 63..=122 {
                assert_eq!(step(&mut q, &reading(f64::from(time), 35), &need), None);
                if time >= 76 {
                    assert_eq!(
                        q.cap(),
                        Some(60 * GIB),
                        "bounded by the ceiling under sustained pressure"
                    );
                }
            }
            assert_eq!(step(&mut q, &reading(123.0, 90), &need), None);
            assert_eq!(
                q.cap(),
                Some(60 * GIB),
                "quiet time restarts after pressure"
            );
        }
    }

    #[test]
    fn an_oversized_head_can_start_beside_others_when_pressure_clears() {
        let learned = |s: &str| match s {
            "small" => memory(Some(8 * GIB)),
            _ => memory(Some(35 * GIB)),
        };
        // 5 GiB in use: 5 + 10 reserved + 43.75 needed fits under the 60 GiB ceiling.
        let quiet = |time, occupancy| Sample {
            occupancy,
            ..at(time, 95)
        };
        let mut q = Scheduler::new();
        let small = ask(&mut q, 1, "small");
        assert_eq!(step(&mut q, &quiet(0.0, 0.0), &learned), Some(small));
        let big = ask(&mut q, 2, "big");
        // The OS can report warning pressure while the memory level remains high.
        assert_eq!(
            step(
                &mut q,
                &Sample {
                    tight: true,
                    ..quiet(1.0, 0.75)
                },
                &learned
            ),
            None,
            "pressure holds the head even though the reservations fit"
        );
        assert_eq!(
            step(&mut q, &quiet(2.0, 0.75), &learned),
            Some(big),
            "the reservations fit once pressure clears at the same occupancy"
        );
        assert_eq!(
            q.running()[1].exclusive,
            Some(ExclusiveAdmission::Reservations)
        );
    }

    /// After the wait, the fallback may ignore other work's memory, but never lets membrake's
    /// own reservations pass the tight line: two 38.3 GiB reservations wait to run one at a
    /// time.
    #[test]
    fn two_large_reservations_never_run_together_past_the_tight_line() {
        let reservation = 383 * GIB / 10;
        let peak = peak_for_reservation(reservation);
        let learned = |_: &str| memory(Some(peak));
        let reading = |time, level| Sample {
            ram: 96 * GIB,
            occupancy: 0.75,
            ..at(time, level)
        };
        let mut q = Scheduler::new();
        let running = ask(&mut q, 1, "build");
        assert_eq!(step(&mut q, &reading(0.0, 87), &learned), Some(running));
        assert_eq!(
            q.running()[0].reservation(q.sample_time()),
            with_margin(peak)
        );
        let head = ask(&mut q, 2, "build");
        assert_eq!(step(&mut q, &reading(1.0, 35), &learned), None);
        assert_eq!(q.cap(), Some(3744 * GIB / 100), "the head is now oversized");

        let timeout = 1.0 + EXCLUSIVE_WAIT_SECONDS;
        // The two 38.3 GiB reservations alone exceed the tight-line ceiling.
        for time in [2.0, 1.0 + PROBE_AFTER, timeout - 1.0] {
            assert_eq!(
                step(&mut q, &reading(time, 90), &learned),
                None,
                "the head must still be waiting at t = {time}"
            );
        }
        assert_eq!(
            step(&mut q, &reading(timeout, 90), &learned),
            None,
            "76.6 GiB of reservations would pass the 57.6 GiB tight line"
        );
        q.release(running);
        assert_eq!(
            step(&mut q, &reading(timeout + 1.0, 90), &learned),
            Some(head),
            "alone once the first one ends"
        );
        assert_eq!(q.running()[0].exclusive, Some(ExclusiveAdmission::Alone));
    }

    /// With nothing running the next command starts even when memory is tight and it does
    /// not fit. Once it runs the next large command waits.
    #[test]
    fn the_next_command_starts_when_nothing_runs_even_if_it_does_not_fit() {
        let big = |_: &str| memory(Some(30 * GIB));
        let mut q = Scheduler::new();
        let (a, b) = (ask(&mut q, 1, "a"), ask(&mut q, 1, "b"));
        // The tight reading sees 65 GiB in use, above the 60 GiB cap ceiling.
        assert_eq!(
            step(&mut q, &at(0.0, 35), &big),
            Some(a),
            "alone: forward progress even while tight"
        );
        assert_eq!(run(&mut q, 2, 20, 45, &big), None, "now it has to fit");
        assert_eq!(q.waiting().len(), 1);
        q.release(a);
        assert_eq!(step(&mut q, &at(21.0, 45), &big), Some(b), "alone again");
    }

    #[test]
    fn tight_memory_holds_a_large_head_while_another_job_runs() {
        let learned = |_: &str| memory(Some(2 * GIB));
        let mut q = Scheduler::new();
        let running = ask(&mut q, 1, "running");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(running));
        step(&mut q, &at(20.0, 25), &learned);
        let head = ask(&mut q, 2, "head");
        assert_eq!(step(&mut q, &warned(25.0, 46), &learned), None);
        assert!(q.fits_memory(5 * GIB / 2, q.reserved()));
        assert_eq!(q.waiting()[0].id, head);
    }

    #[test]
    fn tight_memory_lets_small_jobs_backfill_within_the_cap() {
        let learned = |name: &str| match name {
            "head" => memory(Some(80 * GIB)),
            // Exactly at the freeze minimum: not small.
            "minimum" => memory(Some(GIB)),
            // Below the freeze minimum, although its reservation (with margin) is not.
            _ => memory(Some(900 * GIB / 1024)),
        };
        let mut q = Scheduler::new();
        let running = ask(&mut q, 1, "running");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(running));
        let wall = calm(20.0).wall;
        let head = ask_at(&mut q, 2, "head", wall);
        let minimum = ask_at(&mut q, 3, "minimum", wall);
        let small = ask_at(&mut q, 4, "small", wall);
        let another = ask_at(&mut q, 5, "another", wall);
        assert_eq!(step(&mut q, &at(20.0, 25), &learned), None, "above the cap");
        let mut out = Vec::new();
        q.step(&warned(25.0, 44), &learned, &mut out);
        assert_eq!(out, [small, another]);
        assert_eq!(
            q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
            [head, minimum]
        );
        assert_eq!(q.running()[1].backfill_for, Some(head));
        assert_eq!(q.running()[2].backfill_for, Some(head));
    }

    #[test]
    fn old_waiters_are_reported_once_per_idle_stall() {
        let mut q = Scheduler::new();
        let first = ask(&mut q, 1, "first");
        let second = ask(&mut q, 2, "second");
        let recent = ask_at(&mut q, 3, "recent", 10.0);
        let stalls =
            |q: &mut Scheduler, wall| q.new_stalls(wall).map(|job| job.id).collect::<Vec<_>>();
        assert!(stalls(&mut q, STALL_WAIT_SECONDS).is_empty());
        assert_eq!(stalls(&mut q, STALL_WAIT_SECONDS + 1.0), [first, second]);
        assert!(stalls(&mut q, STALL_WAIT_SECONDS + 2.0).is_empty());

        let time = STALL_WAIT_SECONDS + 3.0;
        assert_eq!(
            step(
                &mut q,
                &Sample {
                    wall: time,
                    ..at(time, 35)
                },
                &unknown
            ),
            Some(first)
        );
        let mut view = Snapshot::default();
        q.snapshot(&unknown, &mut view);
        assert!(view.waiting.iter().all(|w| !w.stalled));
        assert!(stalls(&mut q, STALL_WAIT_SECONDS + 11.0).is_empty());

        q.release(first);
        assert_eq!(stalls(&mut q, STALL_WAIT_SECONDS + 12.0), [second, recent]);
        q.snapshot(&unknown, &mut view);
        assert!(view.waiting.iter().all(|w| w.stalled));
    }

    /// The cap is what was in use over the last 15 s whenever a reading is tight: here ten
    /// calm seconds at 20 GiB and then 75 GiB, and later only the 75 GiB.
    #[test]
    fn the_cap_is_learned_from_a_tight_episode() {
        let mut q = Scheduler::new();
        run(&mut q, 0, 9, 80, &unknown);
        assert_eq!(q.cap(), Some(60 * GIB));
        step(&mut q, &at(10.0, 25), &unknown);
        assert_eq!(q.cap(), Some(25 * GIB), "(10 x 20 + 75) / 11");
        step(&mut q, &at(11.0, 25), &unknown);
        assert_eq!(q.cap(), Some(350 * GIB / 12), "(10 x 20 + 2 x 75) / 12");
        run(&mut q, 12, 40, 25, &unknown);
        assert_eq!(
            q.cap(),
            Some(60 * GIB),
            "sustained tight memory use is capped at the tight line"
        );
    }

    /// Blocked only by the cap, the cap rises by 5% of RAM after 60 s without pressure, and
    /// again every 60 s; the request that fits at last is admitted.
    #[test]
    fn the_cap_is_probed_upwards_while_a_request_is_blocked_by_it() {
        let need = |s: &str| memory((s == "b").then_some(8 * GIB));
        let mut q = Scheduler::new();
        ask(&mut q, 1, "a");
        assert!(step(&mut q, &warned(0.0, 55), &need).is_some());
        run(&mut q, 1, 10, 57, &need); // 43 GiB in use, the 5 s average settled
        let b = ask(&mut q, 2, "b");
        // 43 + 1 + 10 does not fit under 45 or 50.
        for t in 11..=119 {
            assert_eq!(step(&mut q, &at(f64::from(t), 57), &need), None, "t = {t}");
            assert_eq!(
                q.cap(),
                Some((if t < 60 { 45 } else { 50 }) * GIB),
                "t = {t}"
            );
        }
        assert_eq!(
            step(&mut q, &at(120.0, 57), &need),
            Some(b),
            "55 GiB: 43 + 1 + 10 fits"
        );
        assert_eq!(q.cap(), Some(55 * GIB));
    }

    #[test]
    fn the_start_and_exclusive_reservation_ceiling_follow_the_tight_line() {
        let policy = Policy::default();
        let ceiling = at(0.0, policy.tight_level).used();
        let learned = |name: &str| {
            memory(Some(peak_for_reservation(
                if name == "head" { 50 } else { 10 } * GIB,
            )))
        };
        let mut q = Scheduler::new();
        ask(&mut q, 1, "watch");
        step(&mut q, &calm(0.0), &learned);
        assert!(
            q.cap().unwrap() <= ceiling,
            "starting cap {:?} exceeds {ceiling}",
            q.cap()
        );
        step(&mut q, &warned(1.0, 80), &learned);
        let head = ask(&mut q, 2, "head");
        assert_eq!(
            step(&mut q, &at(2.0, 99), &learned),
            None,
            "1 + 10 + 50 exceeds the tight line"
        );
        assert_eq!(q.waiting()[0].id, head);
        assert_eq!(
            step(&mut q, &at(3.0, 100), &learned),
            None,
            "exactly at the ceiling"
        );
        // A smaller head is eligible for the same exclusive rule below the ceiling.
        q.release(head);
        let smaller = ask(&mut q, 2, "smaller head");
        let learned = |name: &str| {
            memory(Some(peak_for_reservation(
                if name == "smaller head" { 48 } else { 10 } * GIB,
            )))
        };
        assert_eq!(step(&mut q, &at(4.0, 99), &learned), Some(smaller));
        assert_eq!(
            q.running()[1].exclusive,
            Some(ExclusiveAdmission::Reservations)
        );
    }

    #[test]
    fn probing_stops_at_the_tight_line_and_waits_for_a_blocked_request() {
        let huge = |_: &str| memory(Some(95 * GIB));
        let ceiling = at(0.0, Policy::default().tight_level).used();
        let mut q = Scheduler::new();
        ask(&mut q, 1, "a");
        assert!(step(&mut q, &calm(0.0), &huge).is_some());
        assert_eq!(q.running()[0].exclusive, Some(ExclusiveAdmission::Alone));
        step(&mut q, &warned(20.0, 50), &huge);
        let learned = q.cap().unwrap();
        // Nobody waiting: nothing is blocked, so the cap stays where it is.
        run(&mut q, 21, 200, 45, &huge);
        assert_eq!(q.cap(), Some(learned));

        ask(&mut q, 2, "b");
        for t in 201..=600 {
            assert_eq!(step(&mut q, &at(f64::from(t), 45), &huge), None);
            let cap = q.cap().unwrap();
            assert!(cap <= ceiling, "probe raised cap to {cap}, above {ceiling}");
        }
        assert_eq!(q.cap(), Some(ceiling));
    }

    /// Pressure restarts the 60 s: the next probe is 60 s after the last tight reading, from
    /// the cap that reading learned.
    #[test]
    fn a_tight_reading_restarts_the_minute_before_the_next_probe() {
        let need = |_: &str| memory(Some(40 * GIB));
        let mut q = Scheduler::new();
        ask(&mut q, 1, "a");
        assert!(step(&mut q, &calm(0.0), &need).is_some());
        ask(&mut q, 2, "b");
        run(&mut q, 1, 99, 45, &need);
        assert_eq!(q.cap(), Some(60 * GIB));
        step(&mut q, &warned(100.0, 60), &need);
        let learned = q.cap().unwrap();
        assert_eq!(learned, (14 * 55 + 40) * GIB / 15, "the last 15 s of use");
        run(&mut q, 101, 159, 45, &need);
        assert_eq!(
            q.cap(),
            Some(learned),
            "no probe 59 s after the tight reading"
        );
        step(&mut q, &at(160.0, 45), &need);
        assert_eq!(q.cap(), Some(learned + 5 * GIB));
    }

    #[test]
    fn what_was_learned_about_a_command_replaces_the_default_need() {
        let mut q = Scheduler::new();
        ask(&mut q, 1, "first");
        assert!(step(&mut q, &calm(0.0), &unknown).is_some());
        run(&mut q, 1, 10, 55, &unknown); // 45 GiB in use, the 5 s average settled
        ask(&mut q, 2, "bun run test");
        let need = |q: &Scheduler, learned: &dyn Fn(&str) -> Demand| {
            let mut view = Snapshot::default();
            q.snapshot(learned, &mut view);
            view.waiting[0].need
        };
        assert_eq!(need(&q, &unknown), with_margin(10 * GIB / 11));
        let learned = |s: &str| memory((s == "bun run test").then_some(30 * GIB));
        assert_eq!(need(&q, &learned), with_margin(30 * GIB));

        // 45 + 37.5 is over the 60 GiB cap; 45 + the default 1 is not.
        assert_eq!(run(&mut q, 11, 20, 55, &learned), None);
        assert_eq!(
            q.waiting().len(),
            1,
            "held back by what it was seen to need"
        );
        assert!(
            step(&mut q, &at(21.0, 55), &unknown).is_some(),
            "admitted with the default"
        );
    }

    #[test]
    fn cold_reservations_have_a_four_gib_floor_even_on_small_machines() {
        let mut q = Scheduler::new();
        let cold = |_: &str| Demand::default();
        let a = ask(&mut q, 1, "cold a");
        let b = ask(&mut q, 1, "cold b");
        let small = Sample {
            ram: 4 * GIB,
            ..calm(0.0)
        };
        assert_eq!(step(&mut q, &small, &cold), Some(a));
        assert_eq!(q.running()[0].need, 4 * GIB);
        assert_eq!(q.waiting()[0].id, b);
        let mut view = Snapshot::default();
        q.snapshot(&cold, &mut view);
        assert_eq!(view.waiting[0].need, 4 * GIB);
    }

    #[test]
    fn reconnection_keeps_the_original_request_order_across_sessions() {
        let mut q = Scheduler::new();
        let new = ask_at(&mut q, 2, "new", 30.0);
        let retry = ask_at(&mut q, 1, "old", 10.0);
        let mut view = Snapshot::default();
        q.snapshot(&unknown, &mut view);
        assert_eq!(
            view.waiting.iter().map(|w| w.id).collect::<Vec<_>>(),
            [retry, new]
        );
        let mut out = Vec::new();
        q.step(&calm(0.0), &unknown, &mut out);
        assert_eq!(out, [retry, new]);
    }

    #[test]
    fn waiting_ci_requests_are_admitted_before_older_default_requests() {
        let mut q = Scheduler::new();
        let wall = calm(0.0).wall;
        let older = ask_at(&mut q, 1, "older", wall);
        let ci = ask_ci_at(&mut q, 2, "ci", wall + 1.0);
        let newer = ask_at(&mut q, 3, "newer", wall + 2.0);

        let mut out = Vec::new();
        q.step(&calm(2.0), &unknown, &mut out);
        assert_eq!(out, [ci, older, newer]);
    }

    #[test]
    fn requests_remain_fifo_within_each_class() {
        let mut q = Scheduler::new();
        let later = ask_at(&mut q, 1, "later", 20.0);
        let ci_later = ask_ci_at(&mut q, 2, "ci later", 40.0);
        let earlier = ask_at(&mut q, 3, "earlier", 10.0);
        let ci_earlier = ask_ci_at(&mut q, 4, "ci earlier", 30.0);
        let ci_tie = ask_ci_at(&mut q, 5, "ci tie", 40.0);
        let tie = ask_at(&mut q, 6, "tie", 20.0);

        let mut view = Snapshot::default();
        q.snapshot(&unknown, &mut view);
        assert_eq!(
            view.waiting.iter().map(|w| w.id).collect::<Vec<_>>(),
            [ci_earlier, ci_later, ci_tie, earlier, later, tie]
        );
    }

    #[test]
    fn a_short_default_request_can_backfill_a_ci_head_without_delaying_it() {
        let mut q = Scheduler::new();
        let learned = |name: &str| {
            let (gib, seconds) = match name {
                "incumbent" => (18, 10),
                "ci" => (36, 2),
                "long" => (2, 20),
                "short" => (2, 2),
                _ => unreachable!(),
            };
            Demand {
                runtime_ms: Some(seconds * 1000),
                ..memory(Some(gib * GIB))
            }
        };
        let wall = calm(0.0).wall;
        let incumbent = ask_at(&mut q, 1, "incumbent", wall);
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(incumbent));

        // Beyond the head's grace period, 20 background + 38.75 ci + 2.5 candidate exceeds the
        // 60 GiB cap, so neither default request fits beside ci and only the short one can
        // finish before it starts.
        let long = ask_at(&mut q, 2, "long", wall - 61.0);
        let ci = ask_ci_at(&mut q, 3, "ci", wall - 60.0);
        let short = ask_at(&mut q, 4, "short", wall + 1.0);
        let mut out = Vec::new();
        q.step(&calm(1.0), &learned, &mut out);
        assert_eq!(out, [short]);
        assert_eq!(
            q.waiting().iter().map(|w| w.id).collect::<Vec<_>>(),
            [ci, long]
        );
    }

    #[test]
    fn a_ci_head_that_does_not_fit_waits_for_memory() {
        let mut q = Scheduler::new();
        let learned = |name: &str| {
            memory(Some(
                GIB * match name {
                    "incumbent" => 16,
                    "ci" => 27,
                    "default" => 12,
                    _ => unreachable!(),
                },
            ))
        };
        let wall = calm(0.0).wall;
        let incumbent = ask_at(&mut q, 1, "incumbent", wall);
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(incumbent));

        // The older request fits alone with the incumbent, but cannot share the CI head's
        // reservation. Without a runtime estimate, it cannot backfill after the grace period.
        ask_at(&mut q, 2, "default", wall - 601.0);
        let ci = ask_ci_at(&mut q, 3, "ci", wall - 600.0);
        assert_eq!(step(&mut q, &calm(1.0), &learned), None);
        let mut view = Snapshot::default();
        q.snapshot(&learned, &mut view);
        assert_eq!(view.waiting[0].id, ci);
        assert!(matches!(view.waiting[0].reason, WaitReason::Cap { .. }));

        q.release(incumbent);
        assert_eq!(step(&mut q, &calm(2.0), &learned), Some(ci));
    }

    /// Within one session the order never changes, whoever else comes and goes, and the
    /// positions told to the clients follow it.
    #[test]
    fn requests_of_one_session_stay_in_arrival_order() {
        let mut q = Scheduler::new();
        let ids: Vec<Id> = ["a", "b", "c", "d"]
            .iter()
            .map(|n| ask(&mut q, 7, n))
            .collect();
        let positions = |q: &Scheduler| {
            let mut view = Snapshot::default();
            q.snapshot(&unknown, &mut view);
            view.waiting
                .iter()
                .map(|w| (w.id, w.position))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            positions(&q),
            [(ids[0], 1), (ids[1], 2), (ids[2], 3), (ids[3], 4)]
        );
        // A request that goes away (its client was killed) closes the gap and moves nobody
        // past anybody.
        assert!(matches!(q.release(ids[1]), Some(Released::Waiting(_))));
        assert_eq!(positions(&q), [(ids[0], 1), (ids[2], 2), (ids[3], 3)]);
        let mut out = Vec::new();
        q.step(&calm(0.0), &unknown, &mut out);
        assert_eq!(out, [ids[0], ids[2], ids[3]]);
    }

    #[test]
    fn a_running_command_is_measured_and_released() {
        let mut q = Scheduler::new();
        let a = ask(&mut q, 1, "a");
        assert!(!q.started(a, 4242, 7), "not admitted yet");
        assert_eq!(step(&mut q, &calm(0.0), &unknown), Some(a));
        assert!(q.started(a, 4242, 7));
        q.observe(a, 3 * GIB, 1.0);
        q.observe(a, 2 * GIB, 2.0);
        let Some(Released::Running(job)) = q.release(a) else {
            panic!("it was running");
        };
        assert_eq!(
            (job.pgid, job.leader_start_us, job.peak),
            (Some(4242), 7, 3 * GIB)
        );
        assert!(q.release(a).is_none(), "released once");
        assert!(q.running().is_empty());
    }

    #[test]
    fn review3_late_backfill_uses_the_arrival_clock_and_margin() {
        let mut q = Scheduler::new();
        let learned = |s: &str| Demand {
            bytes: Some(
                match s {
                    "watch" => 10,
                    "blocker" => 18,
                    "head" => 26,
                    _ => 2,
                } * GIB,
            ),
            runtime_ms: match s {
                "blocker" => Some(10000),
                "late" => Some(500),
                _ => None,
            },
            borrowed: false,
        };
        ask(&mut q, 1, "watch");
        ask(&mut q, 1, "blocker");
        let mut out = Vec::new();
        q.step(&calm(0.0), &learned, &mut out);
        ask(&mut q, 1, "head");
        ask(&mut q, 1, "late");
        q.admit_now(9.4, calm(9.4).wall, &learned, &mut out);
        assert!(out.is_empty());
    }

    fn vm_sample(time: f64, ram_gb: u64, level: i32, vm: VmMemory) -> Sample {
        Sample {
            time,
            wall: 1.7e9 + time,
            ram: ram_gb * GIB,
            level,
            occupancy: 0.1,
            tight: level <= Policy::default().tight_level,
            frozen: false,
            vm: Some(vm),
        }
    }

    /// Regression test for #68: background anonymous memory stays invariant when admitted jobs
    /// allocate uncompressed heap or when the VM compresses pages (job or background).
    #[test]
    fn vm_memory_background_stays_invariant_under_job_allocation_and_compression() {
        let mut q = Scheduler::new();
        let learned = |_: &str| memory(Some(15 * GIB));
        let job = ask(&mut q, 1, "unit");

        // Idle 96 GiB Mac: 6 GiB wired, 42 GiB uncompressed anon, 20 GiB compressed in 10 GiB RAM.
        let idle = VmMemory {
            wired: 6 * GIB,
            internal: 42 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 20 * GIB,
            comp_swapped: 0,
        };
        assert_eq!(
            step(&mut q, &vm_sample(0.0, 96, 82, idle), &learned),
            Some(job)
        );
        assert_eq!(q.used(), 62 * GIB, "idle logical anonymous background");

        // Job allocates 15 GiB uncompressed heap while kern.memorystatus_level stays flat at 82%.
        let mut after_alloc = idle;
        after_alloc.internal += 15 * GIB;
        for t in 1..=6 {
            let time = f64::from(t);
            q.observe(job, 15 * GIB, time);
            step(&mut q, &vm_sample(time, 96, 82, after_alloc), &learned);
        }
        assert_eq!(
            q.used(),
            62 * GIB,
            "background must not collapse when job allocates"
        );

        // Kernel compresses 20 GiB of anonymous pages into 10 GiB of compressor RAM.
        let compressed = VmMemory {
            wired: 6 * GIB,
            internal: after_alloc.internal - 20 * GIB,
            external: 18 * GIB,
            comp_occ: 20 * GIB,
            comp_uncomp: 40 * GIB,
            comp_swapped: 0,
        };
        for t in 7..=12 {
            let time = f64::from(t);
            q.observe(job, 15 * GIB, time);
            step(&mut q, &vm_sample(time, 96, 72, compressed), &learned);
        }
        assert_eq!(
            q.used(),
            62 * GIB,
            "background stays invariant under compression"
        );
    }

    /// Regression test for #68 safety: unqueued background anonymous growth is visible
    /// immediately even while kern.memorystatus_level stays at 80%.
    #[test]
    fn vm_memory_sees_background_growth_while_memorystatus_level_is_flat() {
        let mut q = Scheduler::new();
        let learned = |_: &str| memory(Some(30 * GIB));
        let first = ask(&mut q, 1, "first");
        let idle = VmMemory {
            wired: 6 * GIB,
            internal: 40 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 20 * GIB,
            comp_swapped: 0,
        };
        // Ceiling at R = 2.0, wired = 6 GiB on 96 GiB: 38.4 * 17/27 + 2 * 51.6 = 127.38 GiB.
        assert_eq!(
            step(&mut q, &vm_sample(0.0, 96, 82, idle), &learned),
            Some(first)
        );

        // An unqueued process allocates 55 GiB of anonymous memory while level stays at 80%.
        let bloated = VmMemory {
            internal: 95 * GIB,
            ..idle
        };
        let second = ask(&mut q, 2, "second");
        for t in 1..=6 {
            let time = f64::from(t);
            q.observe(first, 10 * GIB, time);
            assert_eq!(
                step(&mut q, &vm_sample(time, 96, 80, bloated), &learned),
                None,
                "105 GiB background + 33 GiB reserved + 33 GiB need exceeds 127.4 GiB ceiling"
            );
        }
        assert_eq!(q.used(), 105 * GIB);
        assert_eq!(q.waiting()[0].id, second);
    }

    #[test]
    fn vm_memory_cap_ceiling_scales_with_compression_and_handles_wired_bounds() {
        let policy = Policy::default();
        let ceil = |vm: VmMemory| vm_sample(0.0, 96, 80, vm).cap_ceiling(&policy);

        // 1. Measured 2.0x compression ratio, 6 GiB wired: 38.4 * 17/27 + 2.0 * 51.6 = 127.38 GiB.
        let r2 = ceil(VmMemory {
            wired: 6 * GIB,
            internal: 40 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 20 * GIB,
            comp_swapped: 0,
        });
        assert!((r2 as f64 / GIB as f64 - 127.38).abs() < 0.05, "got {r2}");

        // 2. Fallback 1.5x when comp_occ < 1 GiB (fresh boot): 24.18 + 1.5 * 51.6 = 101.58 GiB.
        let boot = ceil(VmMemory {
            wired: 6 * GIB,
            internal: 20 * GIB,
            external: 18 * GIB,
            comp_occ: GIB / 2,
            comp_uncomp: 5 * GIB,
            comp_swapped: 0,
        });
        assert!(
            (boot as f64 / GIB as f64 - 101.58).abs() < 0.05,
            "got {boot}"
        );

        // 3. Upper clamp at 2.0x against synthetic 10:1 zero pages.
        let clamped_hi = ceil(VmMemory {
            wired: 6 * GIB,
            internal: 20 * GIB,
            external: 18 * GIB,
            comp_occ: 5 * GIB,
            comp_uncomp: 50 * GIB,
            comp_swapped: 0,
        });
        assert_eq!(clamped_hi, r2);

        // 4. Lower clamp at 1.0x (incompressible data): 24.18 + 51.6 = 75.78 GiB.
        let clamped_lo = ceil(VmMemory {
            wired: 6 * GIB,
            internal: 20 * GIB,
            external: 18 * GIB,
            comp_occ: 5 * GIB,
            comp_uncomp: 4 * GIB,
            comp_swapped: 0,
        });
        assert!(
            (clamped_lo as f64 / GIB as f64 - 75.78).abs() < 0.05,
            "got {clamped_lo}"
        );

        // 5. Swapped-out pages must not inflate the compression ratio, while staying in used().
        let swapped = VmMemory {
            wired: 6 * GIB,
            internal: 20 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 10 * GIB,
            comp_swapped: 20 * GIB,
        };
        let swapped_sample = vm_sample(0.0, 96, 80, swapped);
        assert_eq!(
            swapped_sample.cap_ceiling(&policy),
            clamped_lo,
            "swapped pages must not raise an incompressible workload's ratio above 1.0x"
        );
        assert_eq!(
            swapped_sample.used(),
            50 * GIB,
            "used() keeps swapped pages to match ri_phys_footprint"
        );

        // 6. Wired exceeding tight_used (e.g. 80 GiB pinned by GPU): 16 * 17/27 = 10.07 GiB.
        let heavy_wired = ceil(VmMemory {
            wired: 80 * GIB,
            internal: 4 * GIB,
            external: 4 * GIB,
            comp_occ: 2 * GIB,
            comp_uncomp: 4 * GIB,
            comp_swapped: 0,
        });
        assert!(
            (heavy_wired as f64 / GIB as f64 - 10.07).abs() < 0.05,
            "got {heavy_wired}"
        );
    }

    #[test]
    fn vm_memory_learned_cap_tracks_ceiling_across_wired_jitter_and_probes_back() {
        let mut q = Scheduler::new();
        let base = VmMemory {
            wired: 6 * GIB,
            internal: 40 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 20 * GIB,
            comp_swapped: 0,
        };
        let s0 = vm_sample(0.0, 96, 80, base);
        let c0 = s0.cap_ceiling(&Policy::default());
        step(&mut q, &s0, &unknown);
        assert_eq!(q.cap(), Some(c0));
        assert_eq!(q.learned_cap(), None);

        // Transient +2 GiB wired spike lowers the ceiling, then recovers immediately when wired falls.
        let spiked = VmMemory {
            wired: 8 * GIB,
            ..base
        };
        let s1 = vm_sample(1.0, 96, 80, spiked);
        step(&mut q, &s1, &unknown);
        assert!(q.cap().unwrap() < c0);
        step(&mut q, &vm_sample(2.0, 96, 80, base), &unknown);
        assert_eq!(
            q.cap(),
            Some(c0),
            "wired jitter must not latch cap downward"
        );

        // A real tight reading learns a lower cap; probing climbs back and clears learned_cap.
        let job_a = ask(&mut q, 1, "a");
        let big = |_: &str| memory(Some(60 * GIB));
        assert_eq!(
            step(&mut q, &vm_sample(3.0, 96, 80, base), &big),
            Some(job_a)
        );
        let tight_vm = VmMemory {
            wired: 6 * GIB,
            internal: 75 * GIB,
            external: 18 * GIB,
            comp_occ: 20 * GIB,
            comp_uncomp: 40 * GIB,
            comp_swapped: 0,
        };
        let mut tight = vm_sample(20.0, 96, 40, tight_vm);
        tight.tight = true;
        step(&mut q, &tight, &big);
        assert!(q.learned_cap().is_some());
        let learned = q.cap().unwrap();
        assert!(learned < c0);

        ask(&mut q, 2, "b");
        for step_idx in 1..=6 {
            let t = 20.0 + f64::from(step_idx) * PROBE_AFTER;
            step(&mut q, &vm_sample(t, 96, 80, base), &big);
        }
        assert_eq!(q.learned_cap(), None);
        assert_eq!(q.cap(), Some(c0));
    }

    #[test]
    fn cold_default_stays_bounded_when_vm_cap_exceeds_ram() {
        let mut q = Scheduler::new();
        let cold = |_: &str| Demand::default();
        let vm = VmMemory {
            wired: 6 * GIB,
            internal: 40 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 20 * GIB,
            comp_swapped: 0,
        };
        let id = ask(&mut q, 1, "new-job");
        assert_eq!(step(&mut q, &vm_sample(0.0, 96, 80, vm), &cold), Some(id));
        assert!(q.cap().unwrap() > 96 * GIB);
        assert_eq!(
            q.running()[0].need,
            percent(96 * GIB, 60) / 8,
            "cold default stays at 7.2 GiB on 96 GiB RAM instead of scaling with logical cap"
        );
    }

    /// Regression test for #38 on the VM basis: after `EXCLUSIVE_WAIT_SECONDS`, the timed-out
    /// exclusive check ignores background memory and therefore checks our own reservations
    /// against the physical tight line (no compression credit), never the ~127 GiB logical cap.
    #[test]
    fn vm_memory_timed_out_exclusive_head_respects_physical_tight_line() {
        let mut q = Scheduler::new();
        let big = |_: &str| memory(Some(35 * GIB)); // 38.5 GiB with 10% margin; 2x = 77 GiB
        let base = VmMemory {
            wired: 6 * GIB,
            internal: 15 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 20 * GIB,
            comp_swapped: 0,
        };
        let first = ask(&mut q, 1, "first");
        assert_eq!(
            step(&mut q, &vm_sample(0.0, 96, 80, base), &big),
            Some(first)
        );

        // Tight reading lowers the learned cap to 35 GiB (< 38.5 GiB need), making `second` exclusive.
        let mut tight = vm_sample(1.0, 96, 40, base);
        tight.tight = true;
        step(&mut q, &tight, &big);
        assert!(q.cap().unwrap() < with_margin(35 * GIB));

        // Background rises to 60 GiB so background + reserved + need (137 GiB) exceeds logical cap.
        let busy = VmMemory {
            wired: 6 * GIB,
            internal: 40 * GIB,
            external: 18 * GIB,
            comp_occ: 10 * GIB,
            comp_uncomp: 20 * GIB,
            comp_swapped: 0,
        };
        let second = ask(&mut q, 2, "second");
        assert_eq!(step(&mut q, &vm_sample(2.0, 96, 80, busy), &big), None);

        // Even after waiting past EXCLUSIVE_WAIT_SECONDS on a fresh calm reading, 77 GiB of our
        // own reservations exceeds the 57.6 GiB physical tight line (despite being < 127.4 GiB).
        assert_eq!(
            step(
                &mut q,
                &vm_sample(2.0 + EXCLUSIVE_WAIT_SECONDS + 1.0, 96, 80, busy),
                &big
            ),
            None,
            "two 38.5 GiB reservations must not run together via timed-out exclusive admission"
        );

        // Once the first finishes, the exclusive head starts alone.
        q.release(first);
        assert_eq!(
            step(
                &mut q,
                &vm_sample(2.0 + EXCLUSIVE_WAIT_SECONDS + 2.0, 96, 80, busy),
                &big
            ),
            Some(second)
        );
    }

    #[test]
    fn post_peak_decay_frees_dead_reservation_smoothly_and_keeps_brake_limit() {
        let mut q = Scheduler::new();
        let learned = |name: &str| match name {
            "spike" => memory(Some(20 * GIB)),
            "waiter" => memory(Some(24 * GIB)),
            _ => unreachable!(),
        };
        let spike = ask(&mut q, 1, "spike");
        assert_eq!(step(&mut q, &at(0.0, 75), &learned), Some(spike));
        let start_need = q.running()[0].need;
        assert_eq!(start_need, with_margin(20 * GIB));

        // Ramp to 20 GiB by t = 10 s, then drop to 5 GiB for the rest of the run,
        // keeping unattributed background memory steady at 25 GiB throughout.
        let waiter = ask(&mut q, 2, "waiter");
        let reading = |time: f64, bytes_gib: i32| at(time, 75 - bytes_gib);
        for t in 1..=39_u32 {
            let time = f64::from(t);
            let bytes_gib = if t <= 10 { (t * 2) as i32 } else { 5 };
            q.observe(spike, bytes_gib as u64 * GIB, time);
            assert_eq!(
                step(&mut q, &reading(time, bytes_gib), &learned),
                None,
                "before plateau at t={t}"
            );
        }
        assert_eq!(q.used(), 25 * GIB);
        assert_eq!(
            q.reserved(),
            with_margin(20 * GIB),
            "full peak charge held until plateau completes"
        );

        // At t = 40 s (30 s after peak at t = 10 s, and 20+ s steady at 5 GiB), smooth decay
        // begins and glides down toward 110% of 5 GiB = 5.5 GiB over DECAY_RAMP_SECONDS (15 s).
        let mut waiter_started_at = None;
        let mut prev_res = with_margin(20 * GIB);
        for t in 40..=55_u32 {
            let time = f64::from(t);
            q.observe(spike, 5 * GIB, time);
            if waiter_started_at.is_none()
                && step(&mut q, &reading(time, 5), &learned) == Some(waiter)
            {
                waiter_started_at = Some(t);
            } else if waiter_started_at.is_some() {
                step(&mut q, &reading(time, 5), &learned);
            }
            let spike_res = q.running()[0].reservation(time);
            assert!(
                spike_res <= prev_res,
                "reservation must decay monotonically at t={t}: {spike_res} > {prev_res}"
            );
            prev_res = spike_res;
        }
        // Smooth decay must not drop all 16.5 GiB in one tick, and must admit the waiter once
        // enough dead reservation clears (25 background + spike_res + 26.4 waiter < 60 GiB).
        let started = waiter_started_at.expect("waiter starts once dead peak decays");
        assert!(started > 40 && started <= 55, "started at t={started}");
        assert_eq!(
            q.running()[0].reservation(55.0),
            with_margin(5 * GIB),
            "settles at 110% of recent 20 s max"
        );
        // The brake's victim-ranking limit remains the starting reservation throughout.
        assert!(matches!(
            q.running()[0].limit(),
            ReservationLimit::Learned(limit) if limit == start_need
        ));
    }

    #[test]
    fn post_peak_decay_enforces_floor_ignores_brief_dips_and_snaps_back_on_regrowth() {
        let mut q = Scheduler::new();
        let learned = |_: &str| memory(Some(20 * GIB));
        let job = ask(&mut q, 1, "multi-phase");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(job));

        // Phase 1: hold 20 GiB for 31 s to plateau at 20 GiB.
        for t in 1..=31_u32 {
            let time = f64::from(t);
            q.observe(job, 20 * GIB, time);
            step(&mut q, &calm(time), &learned);
        }
        assert_eq!(q.running()[0].reservation(31.0), with_margin(20 * GIB));

        // Brief 10 s dip to 1 GiB then back to 20 GiB: recent 20 s max stays 20 GiB, no decay.
        for t in 32..=41_u32 {
            let time = f64::from(t);
            q.observe(job, GIB, time);
            step(&mut q, &calm(time), &learned);
            assert_eq!(
                q.running()[0].reservation(time),
                with_margin(20 * GIB),
                "brief dip at t={t} must not decay reservation"
            );
        }
        q.observe(job, 20 * GIB, 42.0);
        step(&mut q, &calm(42.0), &learned);

        // Sustained drop to 1 GiB (below the 20% floor of 22 GiB = 4.4 GiB) for 40 s.
        for t in 43..=82_u32 {
            let time = f64::from(t);
            q.observe(job, GIB, time);
            step(&mut q, &calm(time), &learned);
        }
        let expected_floor = with_margin(20 * GIB) / DECAY_FLOOR_DIVISOR;
        assert_eq!(
            q.running()[0].reservation(82.0),
            expected_floor,
            "decay stops at the 20% peak floor"
        );

        // Slow creeping regrowth: +3% stays decayed, +6% (>5% over 1 GiB decay_ref) snaps back
        // immediately to full reservation for at least COLD_PLATEAU_SECONDS (30 s).
        q.observe(job, GIB + GIB / 30, 83.0);
        step(&mut q, &calm(83.0), &learned);
        assert_eq!(
            q.running()[0].reservation(83.0),
            expected_floor,
            "small jitter <= 5% does not trigger snap-back"
        );

        q.observe(job, GIB + GIB / 15, 84.0);
        step(&mut q, &calm(84.0), &learned);
        assert_eq!(
            q.running()[0].reservation(84.0),
            with_margin(20 * GIB),
            ">5% regrowth immediately snaps back to full peak/starting reservation"
        );
        // Cooldown holds full reservation for at least 30 s even if footprint drops back.
        for t in 85..114_u32 {
            let time = f64::from(t);
            q.observe(job, GIB, time);
            step(&mut q, &calm(time), &learned);
            assert_eq!(
                q.running()[0].reservation(time),
                with_margin(20 * GIB),
                "cooldown holds full reservation at t={t}"
            );
        }
    }

    #[test]
    fn young_jobs_in_same_class_prefer_longest_learned_runtime_with_aging_bound() {
        let learned = |name: &str| {
            let (gib, seconds) = match name {
                "incumbent" => (25, 100),
                "short" => (10, 60),
                "longest" => (10, 220),
                "medium" => (10, 140),
                "default-long" => (10, 600),
                _ => unreachable!(),
            };
            Demand {
                runtime_ms: Some(seconds * 1000),
                ..memory(Some(gib * GIB))
            }
        };
        let mut q = Scheduler::new();
        let wall0 = calm(0.0).wall;
        let incumbent = ask_ci_at(&mut q, 1, "incumbent", wall0);
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(incumbent));

        // Burst arrives while cap only leaves room for 1 more job (20 bg + 27.5 incumbent + 11 = 58.5 < 60).
        let default_long = ask_at(&mut q, 2, "default-long", wall0 + 1.0);
        let short = ask_ci_at(&mut q, 3, "short", wall0 + 2.0);
        let medium = ask_ci_at(&mut q, 4, "medium", wall0 + 3.0);
        let longest = ask_ci_at(&mut q, 5, "longest", wall0 + 4.0);

        // Snapshot before admission shows CI jobs in LPT order ahead of Default.
        let mut view = Snapshot::default();
        q.snapshot(&learned, &mut view);
        // Before updating wall to wall0 + 4, wait times are negative/young -> LPT order.
        assert_eq!(
            view.waiting.iter().map(|w| w.id).collect::<Vec<_>>(),
            [longest, medium, short, default_long]
        );
        assert_eq!(
            view.waiting.iter().map(|w| w.position).collect::<Vec<_>>(),
            [1, 2, 3, 4]
        );

        // At t = 5, one slot is open -> longest CI job (220 s) starts first!
        assert_eq!(step(&mut q, &calm(5.0), &learned), Some(longest));

        // Hold remaining jobs until `short` ages past 60 s (wall0 + 62 s), while a fresh
        // 300 s CI job arrives late: aging puts `short` ahead of both `medium` (still 59 s)
        // and any fresh young job so short jobs cannot starve.
        let fresh_huge_rt = ask_ci_at(&mut q, 6, "longest", wall0 + 61.0);
        q.release(longest);
        // At t = 62.0: short waited 60 s (aged), medium waited 59 s (young), fresh waited 1 s.
        assert_eq!(
            step(&mut q, &calm(62.0), &learned),
            Some(short),
            "aged short job regains FIFO priority over younger longer-runtime jobs"
        );
        // Next slot at t = 63.0: medium is now aged (60 s), beating fresh_huge_rt (2 s).
        q.release(short);
        assert_eq!(
            step(&mut q, &calm(63.0), &learned),
            Some(medium),
            "aged medium beats younger longer job"
        );
        q.release(medium);
        assert_eq!(
            step(&mut q, &calm(64.0), &learned),
            Some(fresh_huge_rt),
            "CI still precedes Default"
        );
        q.release(fresh_huge_rt);
        assert_eq!(step(&mut q, &calm(65.0), &learned), Some(default_long));
    }

    #[test]
    fn critical_path_head_is_protected_from_delaying_backfill_during_first_minute() {
        // Running: blocker (10 GiB, 50 s) + steady (20 GiB, 250 s) = 33 GiB + 17 GiB bg = 50 GiB.
        // Cap = 60 GiB -> 10 GiB free now.
        // Waiting (both arrived at t = 5 s, young):
        // - critical: 11 GiB (12.1 GiB reserved), 220 s -> LPT head, misses by 2.1 GiB.
        // - jumper:   9 GiB (9.9 GiB reserved), 120 s -> fits now (9.9 < 10), would neither finish
        //   before blocker ends at t = 50 nor fit alongside critical when blocker ends
        //   (17 + 22 + 12.1 + 9.9 = 61 GiB >= 60 GiB).
        let learned = |name: &str| {
            let (gib, seconds) = match name {
                "blocker" => (10, 50),
                "steady" => (20, 250),
                "critical" => (11, 220),
                "jumper" => (9, 120),
                "quick" => (8, 30),
                _ => unreachable!(),
            };
            Demand {
                runtime_ms: Some(seconds * 1000),
                ..memory(Some(gib * GIB))
            }
        };
        let mut q = Scheduler::new();
        let wall0 = at(0.0, 83).wall; // 17 GiB background
        let blocker = ask_ci_at(&mut q, 1, "blocker", wall0);
        let steady = ask_ci_at(&mut q, 2, "steady", wall0);
        let mut out = Vec::new();
        q.step(&at(0.0, 83), &learned, &mut out);
        assert_eq!(out, [steady, blocker]);

        // Both arrive at t = 5 s (young, < 60 s wait). 17 + 33 = 50 GiB used+reserved -> 10 GiB free.
        let jumper = ask_ci_at(&mut q, 3, "jumper", wall0 + 5.0);
        let critical = ask_ci_at(&mut q, 4, "critical", wall0 + 5.0);
        // jumper (9.9 GiB) fits now, but at t = 50 s (blocker ends): 17 + 22 + 12.1 + 9.9 = 61 GiB >= 60.
        // Without protection, young head would let jumper jump ahead and delay critical past t = 50.
        assert_eq!(
            step(&mut q, &at(5.0, 83), &learned),
            None,
            "jumper must not delay the young critical-path head"
        );
        let mut view = Snapshot::default();
        q.snapshot(&learned, &mut view);
        assert_eq!(view.waiting[0].id, critical);
        assert_eq!(view.waiting[1].id, jumper);

        // A genuinely short job (`quick`, 30 s, backfill_end = 6 + 30 + 7.5 = 43.5 <= 50) CAN
        // still backfill safely without delaying `critical`.
        let quick = ask_ci_at(&mut q, 5, "quick", wall0 + 5.0);
        assert_eq!(
            step(&mut q, &at(6.0, 83), &learned),
            Some(quick),
            "short backfill finishing before blocker ends still runs"
        );
        q.release(quick);

        // When blocker finishes at t = 50 (both waiters waited 45 s < 60 s), critical starts first.
        q.release(blocker);
        assert_eq!(step(&mut q, &at(50.0, 83), &learned), Some(critical));
    }

    #[test]
    fn post_peak_decay_requires_minimum_samples_in_window() {
        let mut q = Scheduler::new();
        let learned = |_: &str| memory(Some(20 * GIB));
        let job = ask(&mut q, 1, "sparse");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(job));

        // 16 samples between t = 10 s and t = 17.5 s (0.5 s apart) at 20 GiB plus 6 sparse
        // 4 s samples at 5 GiB through t = 40 s give 22 samples over 30 s (satisfying the
        // 20-sample plateau) while leaving only 6 samples (< DECAY_WINDOW_SAMPLES = 15) in
        // the trailing 20 s decay window.
        for half in 20..=35_u32 {
            let time = f64::from(half) * 0.5;
            q.observe(job, 20 * GIB, time);
            step(&mut q, &calm(time), &learned);
        }
        for time in [20.0, 24.0, 28.0, 32.0, 36.0, 40.0] {
            q.observe(job, 5 * GIB, time);
            step(&mut q, &calm(time), &learned);
        }
        assert!(q.running()[0].has_plateaued());
        assert_eq!(
            q.running()[0].reservation(40.0),
            with_margin(20 * GIB),
            "sparse readings inside the 20 s window must not trigger decay"
        );
    }

    #[test]
    fn fits_spare_budgets_a_decayed_incumbent_that_can_coexist_with_head() {
        // Background = 20 GiB, cap = 60 GiB (40 GiB room).
        // decayed: peaked at 20 GiB (22 GiB peak charge), decayed to 5.5 GiB.
        // blocker: 20 GiB (22 GiB charge), no learned runtime -> earliest_start is None.
        // head:    25 GiB (27.5 GiB charge) -> 20 + 27.5 + 22 = 69.5 >= 60 (cannot coexist with
        //          decayed at peak), BUT 20 + 27.5 + 5.5 = 53 < 60 (CAN coexist with decayed now!).
        // small:   8 GiB (8.8 GiB charge) -> fits now (20 + 5.5 + 22 + 8.8 = 56.3 < 60),
        //          but would block head alongside decayed once blocker exits
        //          (20 + 27.5 + 5.5 + 8.8 = 61.8 >= 60).
        let learned = |name: &str| match name {
            "decayed" | "blocker" => memory(Some(20 * GIB)),
            "head" => memory(Some(25 * GIB)),
            "small" => memory(Some(8 * GIB)),
            _ => unreachable!(),
        };
        let mut q = Scheduler::new();
        let decayed = ask(&mut q, 1, "decayed");
        assert_eq!(step(&mut q, &calm(0.0), &learned), Some(decayed));

        // Drive `decayed` through peak, plateau, and full 15 s decay down to 5.5 GiB.
        let reading = |time: f64, bytes_gib: i32| at(time, 80 - bytes_gib);
        for t in 1..=55_u32 {
            let time = f64::from(t);
            let bytes_gib = if t <= 10 { (t * 2) as i32 } else { 5 };
            q.observe(decayed, bytes_gib as u64 * GIB, time);
            step(&mut q, &reading(time, bytes_gib), &learned);
        }
        assert_eq!(q.running()[0].reservation(55.0), with_margin(5 * GIB));

        // Start `blocker` alongside `decayed`, then queue `head` (aged) and `small`.
        let blocker = ask(&mut q, 2, "blocker");
        q.observe(decayed, 5 * GIB, 56.0);
        assert_eq!(step(&mut q, &reading(56.0, 5), &learned), Some(blocker));

        let head = ask(&mut q, 3, "head");
        let _small = ask(&mut q, 4, "small");
        assert!(q.fits_memory(with_margin(8 * GIB), q.reserved()));
        q.observe(decayed, 5 * GIB, 57.0);
        q.observe(blocker, 20 * GIB, 57.0);
        assert_eq!(
            step(&mut q, &at(57.0, 55), &learned),
            None,
            "small must not backfill when it would block head from running beside decayed"
        );
        q.release(blocker);
        q.observe(decayed, 5 * GIB, 58.0);
        assert_eq!(step(&mut q, &reading(58.0, 5), &learned), Some(head));
    }
}
