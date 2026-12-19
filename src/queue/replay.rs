//! Offline calibration on the fixed November–December 2026 snapshot only.
use super::*;
use crate::recorder::{ScriptedRow, parse_scripted, timestamp};
use crate::signals::Pressure;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

const FROM: u64 = 1_797_105_600; // 2026-12-12 20:00:00 UTC
const CI: RequestClass = RequestClass::Ci;
const CUT: &str = "gate: database cutover-ordering";

fn seconds(s: &str) -> u64 {
    let num = |a, b| s[a..b].parse::<u64>().unwrap();
    let day = match &s[..7] {
        "2026-11" => num(8, 10) as i64 - 42,
        "2026-12" => num(8, 10) as i64 - 12,
        _ => panic!("{s}"),
    };
    (FROM - 20 * 3600).checked_add_signed(day * 86400).unwrap()
        + num(11, 13) * 3600
        + num(14, 16) * 60
        + num(17, 19)
}

fn utc(time: u64) -> String {
    let mut s = String::new();
    timestamp(&mut s, time as f64);
    s
}

fn bytes(s: &str) -> u64 {
    let (value, factor) = if let Some(m) = s.strip_suffix("MiB") {
        (m, GIB / 1024)
    } else {
        (s.strip_suffix("GiB").unwrap(), GIB)
    };
    (value.parse::<f64>().unwrap() * factor as f64).round() as u64
}

// The coarse age only disambiguates overlapping jobs. The event clocks, both
// floored, can differ by one more second than the floored duration.
fn compatible(age: &str, delta: u64) -> bool {
    let (n, unit) = age.split_at(age.len() - 1);
    let width = if unit == "m" { 60 } else { 1 };
    let Ok(n) = n.parse::<u64>() else {
        return false;
    };
    (n * width..=n * width + width).contains(&delta)
}

#[derive(Default)]
struct Request {
    label: String,
    class: RequestClass,
    session: i32,
    ask: u64,
    admit: u64,
    rank: usize,
    need: u64,
    bg: u64,
    cap: u64,
    end: Option<u64>,
    peak: u64,
    success: bool,
    // How far outside the cap the *logged* schedule would be with fixed charges.
    over: i64,
    rounding: u64,
}

type HistoryByLabel = HashMap<String, u64>;

fn learn(history: &mut HistoryByLabel, label: &str, duration: u64) {
    if duration > 0 {
        let old = history.entry(label.to_owned()).or_default();
        *old = (*old).max(duration * 1000);
    }
}

fn lines(dir: &Path, name: &str) -> impl Iterator<Item = String> {
    [format!("{name}.1"), name.to_owned()]
        .into_iter()
        .flat_map(move |file| {
            BufReader::new(File::open(dir.join(file)).unwrap())
                .lines()
                .map(Result::unwrap)
        })
}

fn trace(dir: &Path) -> (Vec<Request>, HistoryByLabel) {
    let mut history = HistoryByLabel::new();
    let mut warm: HashMap<String, Vec<u64>> = HashMap::new();
    let mut jobs = Vec::<Request>::new();
    let mut waiting = Vec::<usize>::new();
    let mut running = Vec::<usize>::new();
    let (mut seed, mut missed, mut cancelled, mut rank) = (0, 0, 0, 0);
    let (mut asks_tied, mut ends_tied, mut ask_miss, mut end_miss) = (0, 0, 0, 0);
    for line in lines(dir, "events.log") {
        let Some((date, event)) = line.split_once(" queue ") else {
            continue;
        };
        let t = seconds(date);
        if t < FROM {
            if let Some((label, _)) = event
                .strip_prefix("admit ")
                .and_then(|s| s.rsplit_once(" (session "))
            {
                warm.entry(label.to_owned()).or_default().push(t);
            } else if let Some((label, end)) = event.rsplit_once(" finished after ") {
                let age = end.split_whitespace().next().unwrap();
                let start = warm.get_mut(label).and_then(|v| {
                    v.iter()
                        .position(|&s| s <= t && compatible(age, t - s))
                        .map(|i| v.remove(i))
                });
                if end.contains("(exit 0)") {
                    match start {
                        Some(s) if t > s => {
                            learn(&mut history, label, t - s);
                            seed += 1;
                        }
                        None => missed += 1,
                        _ => {}
                    }
                }
            }
            continue;
        }
        if let Some((label, who)) = event.rsplit_once(" asks for a turn (pid ") {
            let (uid, session) = who
                .split_once(", uid ")
                .unwrap()
                .1
                .split_once(", session ")
                .unwrap();
            waiting.push(jobs.len());
            jobs.push(Request {
                ask: t,
                label: label.to_owned(),
                session: session.trim_end_matches(')').parse().unwrap(),
                class: if uid == "533" {
                    CI
                } else {
                    RequestClass::Default
                },
                ..Default::default()
            });
        } else if let Some(admit) = event.strip_prefix("admit ") {
            let (label, rest) = admit.rsplit_once(" (session ").unwrap();
            let (session, rest) = rest.split_once(") after ").unwrap();
            let session = session.parse::<i32>().unwrap();
            let (age, rest) = rest.split_once(": expects ").unwrap();
            let (need, rest) = rest.split_once(", ").unwrap();
            let (bg, rest) = rest.split_once(" background, ").unwrap();
            let cap = rest.split_once(" cap").unwrap().0;
            let mut matches = waiting
                .iter()
                .enumerate()
                .filter(|&(_, &i)| jobs[i].label == label && jobs[i].session == session);
            let first = matches.clone().next().unwrap_or_else(|| panic!("{line}"));
            let mut fits = matches
                .by_ref()
                .filter(|&(_, &i)| compatible(age, t - jobs[i].ask));
            let index = fits
                .next()
                .unwrap_or_else(|| {
                    ask_miss += 1;
                    println!(
                        "ask age mismatch {date} {}s vs {age}",
                        t - jobs[*first.1].ask
                    );
                    first
                })
                .0;
            asks_tied += usize::from(fits.next().is_some());
            let i = waiting.remove(index);
            let total =
                running.iter().map(|&j| jobs[j].need).sum::<u64>() + bytes(need) + bytes(bg);
            let j = &mut jobs[i];
            j.admit = t;
            j.need = bytes(need);
            j.bg = bytes(bg);
            j.cap = bytes(cap);
            j.rank = rank;
            j.over = total as i64 - j.cap as i64;
            j.rounding = (running.len() as u64 + 3) * GIB.div_ceil(20);
            rank += 1;
            running.push(i);
        } else if let Some((label, rest)) = event.rsplit_once(" finished after ") {
            let age = rest.split_whitespace().next().unwrap();
            let peak = rest.rsplit_once(", peak ").unwrap().1;
            let (peak, reserved) = match peak.split_once(" of ") {
                Some((peak, tail)) => (peak, Some(bytes(tail.split_whitespace().next().unwrap()))),
                None => (peak, None),
            };
            let matches = running.iter().enumerate().filter(|&(_, &i)| {
                jobs[i].label == label && reserved.is_none_or(|v| jobs[i].need == v)
            });
            let first = matches.clone().next().unwrap_or_else(|| panic!("{line}"));
            let mut fits = matches.filter(|&(_, &i)| compatible(age, t - jobs[i].admit));
            let index = fits
                .next()
                .unwrap_or_else(|| {
                    end_miss += 1;
                    println!(
                        "finish age mismatch {date} {}s vs {age}",
                        t - jobs[*first.1].admit
                    );
                    first
                })
                .0;
            ends_tied += usize::from(fits.next().is_some());
            let j = &mut jobs[running.remove(index)];
            j.end = Some(t);
            j.peak = bytes(peak.split_whitespace().next().unwrap());
            j.success = rest.contains("(exit 0)");
        } else if let Some((label, rest)) = event.rsplit_once(" left the queue after ") {
            let session = rest
                .rsplit_once("(session ")
                .unwrap()
                .1
                .trim_end_matches(')')
                .parse::<i32>()
                .unwrap();
            let index = waiting
                .iter()
                .position(|&i| jobs[i].label == label && jobs[i].session == session)
                .unwrap();
            waiting.remove(index);
            cancelled += 1;
        }
    }
    assert!(waiting.is_empty());
    println!(
        "seed={seed} nonzero successes, labels={}, unmatched successes={missed}",
        history.len()
    );
    println!(
        "asks={} admitted={rank} cancelled={cancelled} open={} ask_ties={asks_tied} finish_ties={ends_tied} ask_age_misses={ask_miss} finish_age_misses={end_miss}",
        jobs.len(),
        running.len()
    );
    for &i in &running {
        println!(
            "open {} {:?} {}",
            utc(jobs[i].admit),
            jobs[i].class,
            jobs[i].label
        );
    }
    jobs.retain(|j| j.admit != 0);
    assert!(jobs.windows(2).all(|w| w[0].ask <= w[1].ask));
    (jobs, history)
}

#[derive(Clone, Copy)]
struct Reading {
    bg: u64,
    cap: u64,
    tight: bool,
    freeze: bool,
    ram: u64,
    ceiling: u64,
    physical: u64,
}

fn readings(dir: &Path, jobs: &[Request]) -> BTreeMap<u64, Reading> {
    // Background is the actual five-second average seen by the broker. Raw
    // internal + compressor totals include the jobs, so cannot replace it.
    let mut anchors = BTreeMap::new();
    let mut ordered: Vec<_> = jobs.iter().collect();
    ordered.sort_by_key(|j| j.rank);
    for j in ordered {
        anchors.insert(j.admit, (j.bg, j.cap));
    }
    let mut readings = BTreeMap::new();
    let policy = Policy::default();
    let (mut rows, mut tight, mut scans, mut freeze_count) = (0, 0, 0, 0);
    for line in lines(dir, "samples.tsv") {
        if line.starts_with("time\t") {
            continue;
        }
        let ScriptedRow::Signals(s) = parse_scripted(&line).unwrap() else {
            panic!()
        };
        let t = s.wall as u64;
        if t < FROM {
            continue;
        }
        let mut fields = line.split('\t').skip(11);
        let is_tight = fields.next().unwrap() == "1";
        scans += usize::from(fields.next() != Some("") || fields.next() != Some(""));
        rows += 1;
        tight += usize::from(is_tight);
        let freeze = policy.freeze_pressure(&s, is_tight) || s.pressure == Pressure::Critical;
        freeze_count += usize::from(freeze);
        let sample = Sample {
            time: s.time,
            wall: s.wall,
            ram: s.ram,
            level: s.level,
            occupancy: s.occupancy(),
            tight: is_tight,
            frozen: false,
            vm: s.vm,
        };
        let (ceiling, physical) = sample.ceilings(&policy);
        let (&l, &(bg0, cap0)) = anchors
            .range(..=t)
            .next_back()
            .unwrap_or(anchors.first_key_value().unwrap());
        let (&r, &(bg1, cap1)) = anchors
            .range(t..)
            .next()
            .unwrap_or(anchors.last_key_value().unwrap());
        let interp = |a: u64, b: u64| {
            if l == r {
                a
            } else {
                (a as f64 + (b as f64 - a as f64) * (t - l) as f64 / (r - l) as f64).round() as u64
            }
        };
        let cap = if t == l {
            cap0
        } else {
            interp(cap0, cap1).min(ceiling)
        };
        readings.insert(
            t,
            Reading {
                bg: interp(bg0, bg1),
                cap,
                tight: is_tight,
                freeze,
                ram: s.ram,
                ceiling,
                physical,
            },
        );
    }
    println!(
        "samples={rows} with_jobs_or_reservations={scans} tight={tight} freeze={freeze_count} anchors={} through={}",
        anchors.len(),
        utc(*readings.last_key_value().unwrap().0)
    );
    // A second with no sample can still contain an arrival or release.
    for (&t, &(bg, cap)) in &anchors {
        let prev = *readings.range(..=t).next_back().unwrap().1;
        readings.insert(t, Reading { bg, cap, ..prev });
    }
    readings
}

#[derive(Default, Clone)]
struct ResultA {
    start: u64,
    rank: usize,
    backfill_for: Option<usize>,
    estimate: Option<u64>,
}

struct Decision {
    running: Vec<(usize, u64)>,
    head: Option<usize>,
    waiting: Vec<(usize, WaitReason)>,
}

fn replay_a(
    jobs: &[Request],
    mut history: HistoryByLabel,
    inputs: &BTreeMap<u64, Reading>,
) -> (Vec<ResultA>, BTreeMap<u64, Decision>) {
    let mut q = Scheduler::new();
    let mut results = vec![ResultA::default(); jobs.len()];
    let mut due = BTreeMap::<u64, Vec<usize>>::new();
    let mut asks = jobs.iter().enumerate().peekable();
    let mut out = Vec::new();
    let mut rank = 0;
    let cold = bytes("7.2GiB");
    let mut decisions = BTreeMap::new();
    let anchors: std::collections::BTreeSet<_> = jobs.iter().map(|j| j.admit).collect();
    let (mut samples, mut plateau, mut lower, mut higher, mut decayed) = (0, 0, 0, 0, 0);
    // The signature identifies the recorded charge, while the estimate is
    // learned by label. Unknowns with the same label still share a signature.
    let keys: Vec<_> = jobs
        .iter()
        .map(|j| format!("{}:{}", j.need, j.label))
        .collect();
    let by_key: HashMap<_, _> = keys
        .iter()
        .zip(jobs)
        .map(|(k, j)| (k.as_str(), j))
        .collect();
    for t in FROM..=*inputs.last_key_value().unwrap().0 {
        if q.running.is_empty()
            && q.waiting.is_empty()
            && asks.peek().is_none_or(|(_, j)| j.ask > t)
        {
            continue;
        }
        let (&tick, &s) = inputs.range(..=t).next_back().unwrap();
        // Feed the recorded decision inputs, not the actual admission list.
        // admit_now uses the same admission loop and wait accounting as step.
        q.cap = Some(s.cap);
        q.cap_ceiling = s.ceiling;
        q.physical_ceiling = s.physical;
        q.ram = s.ram;
        q.sample_time = tick as f64;
        q.tight = s.tight;
        q.freeze_pressure = s.freeze;
        q.used = s.bg;
        q.measured_background = s.bg;
        // The retained samples have no per-job footprint. Feed the specified
        // ramp once per sample, using the replayed start and the recorded peak.
        // No direct changes to Running's peak, plateau or reservation.
        if tick == t {
            for n in 0..q.running.len() {
                let id = q.running[n].id;
                let i = id as usize - 1;
                let j = &jobs[i];
                let Some(end) = j.end else { continue };
                let ramp = (end - j.admit).min(COLD_PLATEAU_SECONDS as u64);
                if ramp == 0 || j.peak == 0 {
                    continue;
                }
                let elapsed = (t - results[i].start).min(ramp);
                q.observe(id, j.peak * elapsed / ramp, t as f64);
                let job = &q.running[n];
                let charge = job.reservation(q.sample_time);
                samples += 1;
                plateau += usize::from(job.plateau_peak.is_some());
                lower += usize::from(charge < job.need);
                higher += usize::from(charge > job.need);
                decayed += usize::from(job.decayed_charge.is_some());
            }
        }
        let rank_before = rank;
        loop {
            for i in due.remove(&t).unwrap_or_default() {
                let j = &jobs[i];
                assert!(matches!(q.release(i as Id + 1), Some(Released::Running(_))));
                if j.success {
                    learn(&mut history, &j.label, t - results[i].start);
                }
            }
            let demand = |key: &str| {
                let j = by_key[key];
                Demand {
                    bytes: (j.need != cold).then_some(j.need * 10 / 11),
                    borrowed: false,
                    runtime_ms: history.get(&j.label).copied(),
                }
            };
            q.admit_now(t as f64, t as f64, &demand, &mut out);
            for &id in &out {
                let i = id as usize - 1;
                let j = &jobs[i];
                let r = q.running.iter().find(|r| r.id == id).unwrap();
                assert!(
                    j.need.abs_diff(r.need) <= 1,
                    "{} {} {}",
                    j.label,
                    j.need,
                    r.need
                );
                assert_eq!(results[i].start, 0);
                results[i] = ResultA {
                    start: t,
                    rank,
                    backfill_for: r.backfill_for.map(|n| n as usize - 1),
                    estimate: r.runtime_ms,
                };
                rank += 1;
                if let Some(end) = j.end {
                    due.entry(t + (end - j.admit)).or_default().push(i);
                }
            }
            if due.contains_key(&t) {
                continue;
            }
            let Some((i, j)) = asks.next_if(|(_, j)| j.ask == t) else {
                if rank != rank_before || anchors.contains(&t) {
                    decisions.insert(
                        t,
                        Decision {
                            running: q
                                .running
                                .iter()
                                .map(|r| (r.id as usize - 1, r.reservation(q.sample_time)))
                                .collect(),
                            head: q
                                .next_for_admission(t as f64, &demand)
                                .map(|(n, _)| q.waiting[n].id as usize - 1),
                            waiting: q
                                .waiting
                                .iter()
                                .map(|w| (w.id as usize - 1, w.reason))
                                .collect(),
                        },
                    );
                }
                break;
            };
            let id = q.enqueue(
                j.session,
                j.label.clone(),
                keys[i].clone(),
                j.class,
                t as f64,
            );
            assert_eq!(id, i as Id + 1);
        }
    }
    assert_eq!(rank, jobs.len());
    println!(
        "footprints={samples} plateau={plateau} below_need={lower} above_need={higher} decayed={decayed}"
    );
    (results, decisions)
}

fn score(
    name: &str,
    jobs: &[Request],
    a: &[ResultA],
    select: impl Fn(&Request) -> bool,
) -> (u64, u64) {
    let mut ids: Vec<_> = (0..jobs.len()).filter(|&i| select(&jobs[i])).collect();
    ids.sort_by_key(|&i| jobs[i].rank);
    let mut predicted = ids.clone();
    predicted.sort_by_key(|&i| a[i].rank);
    let moved = ids.iter().zip(&predicted).filter(|(i, k)| i != k).count();
    let mut errors: Vec<_> = ids
        .iter()
        .map(|&i| jobs[i].admit.abs_diff(a[i].start))
        .collect();
    errors.sort_unstable();
    let n = ids.len();
    let p50 = errors[n.div_ceil(2) - 1];
    let p90 = errors[(n * 9).div_ceil(10) - 1];
    let late = ids
        .iter()
        .filter(|&&i| a[i].start > jobs[i].admit + 60)
        .count();
    let early = ids
        .iter()
        .filter(|&&i| jobs[i].admit > a[i].start + 60)
        .count();
    let over = ids
        .iter()
        .filter(|&&i| jobs[i].over > jobs[i].rounding as i64)
        .count();
    println!(
        "{name} n={n} p50={p50} p90={p90} max={} moved={moved} early>60={early} late>60={late} fixed_conflicts={over}",
        errors[n - 1]
    );
    (p50, p90)
}

fn divergence(
    i: usize,
    jobs: &[Request],
    a: &[ResultA],
    decisions: &BTreeMap<u64, Decision>,
    inputs: &BTreeMap<u64, Reading>,
) {
    let j = &jobs[i];
    let gib = |bytes: u64| bytes as f64 / GIB as f64;
    println!(
        "focus {} asked={} need={:.2} logged={} A={} wait={} err={:+}",
        j.label,
        utc(j.ask),
        gib(j.need),
        utc(j.admit),
        utc(a[i].start),
        j.admit - j.ask,
        a[i].start as i64 - j.admit as i64
    );
    let t = j.admit.min(a[i].start);
    let s = inputs.range(..=t).next_back().unwrap().1;
    let d = &decisions[&t];
    let total = d.running.iter().map(|(_, v)| *v).sum::<u64>();
    let reason = d
        .waiting
        .iter()
        .find(|(k, _)| *k == i)
        .map(|(_, why)| why.to_string());
    println!(
        "  A end-of-second {} bg={:.2} cap={:.2} charged={:.2} free={:.2} reason={reason:?}",
        utc(t),
        gib(s.bg),
        gib(s.cap),
        gib(total),
        gib(s.cap) - gib(s.bg) - gib(total)
    );
    if let Some(k) = d.head {
        println!(
            "  A head {} asked={} need={:.2}",
            jobs[k].label,
            utc(jobs[k].ask),
            gib(jobs[k].need)
        );
    }
    for &(k, v) in &d.running {
        println!(
            "  A running {} ask={} start={} need={:.2} charge={:.2} logged_start={}",
            jobs[k].label,
            utc(jobs[k].ask),
            utc(a[k].start),
            gib(jobs[k].need),
            gib(v),
            utc(jobs[k].admit)
        );
    }
    for k in jobs
        .iter()
        .filter(|k| k.admit <= t && k.end.is_none_or(|end| end > t))
    {
        println!(
            "  logged running {} start={} end={:?} need={:.2} peak={:.2}",
            k.label,
            utc(k.admit),
            k.end.map(utc),
            gib(k.need),
            gib(k.peak)
        );
    }
}

#[test]
#[ignore = "needs fixed retained trace directory"]
fn retained_trace_calibration() {
    let dir = std::env::var_os("MEMBRAKE_REPLAY_DATA").unwrap();
    let dir = Path::new(&dir);
    assert_eq!(utc(FROM), "2026-12-12T20:00:00Z");
    let (jobs, history) = trace(dir);
    let inputs = readings(dir, &jobs);
    let (a, decisions) = replay_a(&jobs, history, &inputs);
    let gated = |j: &Request| j.class == CI && j.admit - j.ask >= 5;
    for (class, min_wait) in [(CI, 5), (CI, 0), (RequestClass::Default, 0)] {
        let i = (0..jobs.len())
            .filter(|&i| jobs[i].class == class && jobs[i].admit - jobs[i].ask >= min_wait)
            .max_by_key(|&i| jobs[i].admit.abs_diff(a[i].start))
            .unwrap();
        println!("worst {class:?} wait>={min_wait}");
        divergence(i, &jobs, &a, &decisions, &inputs);
    }
    let (median, p90) = score("ci_waited_5s", &jobs, &a, gated);
    score("all", &jobs, &a, |_| true);
    score("ci", &jobs, &a, |j| j.class == CI);
    score("default", &jobs, &a, |j| j.class != CI);
    score("waited", &jobs, &a, |j| j.ask < j.admit);
    score("ci_waited", &jobs, &a, |j| j.class == CI && j.ask < j.admit);
    score("default_waited", &jobs, &a, |j| {
        j.class != CI && j.ask < j.admit
    });
    score("cutover", &jobs, &a, |j| j.label == CUT);
    let mut waves = Vec::<(u64, u64)>::new();
    for j in jobs.iter().filter(|j| j.class == CI) {
        let end = j.end.unwrap();
        match waves.last_mut() {
            // Group adjacent CI intervals across gaps shorter than two minutes.
            Some((_, right)) if j.ask < *right + 120 => *right = (*right).max(end),
            _ => waves.push((j.ask, end)),
        }
    }
    println!("CI waves (120s idle boundary)={}", waves.len());
    let in_wave = |j: &Request| waves.iter().any(|&(l, r)| l <= j.ask && j.ask <= r);
    score("within_waves", &jobs, &a, in_wave);
    score("default_in_waves", &jobs, &a, |j| {
        in_wave(j) && j.class != CI
    });
    for &(l, r) in &waves {
        score(&format!("{}..{}", utc(l), utc(r)), &jobs, &a, |j| {
            j.class == CI && l <= j.ask && j.ask <= r
        });
    }
    let l = seconds("2026-12-13T02:11:09Z");
    let r = seconds("2026-12-13T02:19:52Z");
    let cut = jobs
        .iter()
        .position(|j| j.label == CUT && j.ask == l + 16)
        .unwrap();
    assert_eq!(jobs[cut].admit - jobs[cut].ask, 436);
    let cut_error = jobs[cut].admit.abs_diff(a[cut].start);
    let ok = median <= 15 && p90 <= 60 && cut_error <= 30;
    println!("gate CI wait>=5s median={median}/15 p90={p90}/60 cutover_error={cut_error}/30");
    divergence(cut, &jobs, &a, &decisions, &inputs);
    let lint = jobs
        .iter()
        .position(|j| {
            j.admit == seconds("2026-12-13T02:16:41Z") && j.label.ends_with(": catch-up lint")
        })
        .unwrap();
    divergence(lint, &jobs, &a, &decisions, &inputs);
    score("49054962379_window", &jobs, &a, |j| {
        l <= j.ask && j.ask <= r
    });
    score("49054962379_CI_window", &jobs, &a, |j| {
        l <= j.ask && j.ask <= r && j.class == CI
    });
    score("49054962379_CI_initial", &jobs, &a, |j| {
        l <= j.ask && j.ask <= l + 25 && j.class == CI
    });
    for (i, j) in jobs
        .iter()
        .enumerate()
        .filter(|(i, j)| (l <= j.ask && j.ask <= r) || a[*i].backfill_for == Some(cut))
    {
        let head = a[i]
            .backfill_for
            .map(|h| format!("{}@{}", jobs[h].label, utc(jobs[h].ask)));
        println!(
            "ask={} logged={} A={} err={:+} est={:?} excess={:+.1} {} for={head:?}",
            utc(j.ask),
            utc(j.admit),
            utc(a[i].start),
            a[i].start as i64 - j.admit as i64,
            a[i].estimate.map(|ms| ms / 1000),
            j.over as f64 / GIB as f64,
            j.label
        );
    }
    let conflict = jobs.iter().max_by_key(|j| j.over).unwrap();
    println!(
        "largest fixed-charge conflict {} {} bg={:.1} cap={:.1} excess={:.1} tolerance={:.2}",
        utc(conflict.admit),
        conflict.label,
        conflict.bg as f64 / GIB as f64,
        conflict.cap as f64 / GIB as f64,
        conflict.over as f64 / GIB as f64,
        conflict.rounding as f64 / GIB as f64
    );
    let mut incumbents = jobs
        .iter()
        .filter(|j| j.rank < conflict.rank && j.end.is_none_or(|t| t > conflict.admit))
        .collect::<Vec<_>>();
    incumbents.push(conflict);
    for j in incumbents {
        println!(
            "  {} {:.2} {}",
            utc(j.admit),
            j.need as f64 / GIB as f64,
            j.label
        );
    }
    println!(
        "policy A calibration: {}",
        if ok {
            "PASS"
        } else {
            "FAIL - stop before comparisons"
        }
    );
    assert!(ok, "policy A does not reproduce the observed schedule");
}
