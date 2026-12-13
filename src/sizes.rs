//! What each kind of command turned out to need: peak memory and runtime per command
//! signature, with separate profiles for labeled runs (see `wire::signature`), so the queue
//! can admit the next `bun run test` knowing how big the last ones were.
//!
//! The maximum memory peak from the five most recent successful observations is retained.
//! An incomplete run can raise an existing memory peak without aging the samples.
//! The runtime estimate for ordering and backfill is likewise the longest of the five most
//! recent successful runtimes; only successful runs are recorded, so a failure never shortens
//! it. The runtime column holds that estimate and a last column holds the recent runtimes; a
//! row from before that column loads its single runtime as one sample. Files written when the
//! queue also learned CPU demand still load; those columns are read past and written empty, so
//! every column keeps its place.

use crate::wire::{self, MAX_SIGNATURE};
use std::collections::HashMap;

/// Signatures kept; past this the least recently used is dropped.
pub const MAX_SIGNATURES: usize = 1000;
const RECENT: usize = 5;

#[derive(Clone)]
struct Peaks<T>([Option<T>; RECENT]);

impl<T: Copy + Ord> Peaks<T> {
    fn load(latest: Option<T>, recent: Option<&str>) -> Self
    where
        T: std::str::FromStr,
    {
        let mut peaks = Self([None; RECENT]);
        if let Some(recent) = recent {
            for value in recent.split(',').filter_map(|v| v.parse::<T>().ok()) {
                peaks.record(value);
            }
        } else if let Some(latest) = latest {
            peaks.record(latest);
        }
        peaks
    }

    fn record(&mut self, value: T) {
        self.0.rotate_left(1);
        self.0[RECENT - 1] = Some(value);
    }

    fn max(&self) -> Option<T> {
        self.0.iter().copied().flatten().max()
    }

    fn append(&self, line: &mut String)
    where
        T: std::fmt::Display,
    {
        use std::fmt::Write as _;
        line.push('\t');
        for (i, value) in self.0.iter().flatten().enumerate() {
            if i > 0 {
                line.push(',');
            }
            let _ = write!(line, "{value}");
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct Demand {
    pub bytes: Option<u64>,
    pub runtime_ms: Option<u64>,
    /// Another label's history: the repository's shared profile or the bare command's.
    pub borrowed: bool,
}

impl Demand {
    pub(crate) fn has_profile(self) -> bool {
        self.bytes.is_some() || self.runtime_ms.is_some()
    }
}

#[derive(Clone)]
struct Entry {
    memory: Peaks<u64>,
    /// A higher peak from an incomplete run, and how many successful samples can still replace it.
    raised_peak: Option<(u64, usize)>,
    seen: u32,
    runtime_ms: Peaks<u64>,
    /// When it was last observed, as a count of the observations since the table began.
    stamp: u64,
}

impl Entry {
    fn memory_peak(&self) -> Option<u64> {
        self.memory
            .max()
            .max(self.raised_peak.map(|(peak, _)| peak))
    }
}

#[derive(Clone, Default)]
pub struct Sizes {
    entries: HashMap<String, Entry>,
    clock: u64,
}

impl Sizes {
    /// Reads the text of a file. Lines that are not an entry are skipped; their number is
    /// returned so the daemon can say so.
    pub fn parse(text: &str) -> (Sizes, usize) {
        let mut sizes = Sizes::default();
        let mut skipped = 0;
        for line in text.lines().filter(|l| !l.is_empty()) {
            let mut f = line.split('\t');
            let entry = (|| {
                let signature = f.next().filter(|s| !s.is_empty())?;
                let peak = f.next()?.parse::<u64>().ok()?;
                let seen = f.next()?.parse::<u32>().ok()?;
                // Learned CPU demand, no longer used.
                f.next();
                let runtime_ms = f.next().and_then(|v| v.parse().ok()).filter(|&ms| ms > 0);
                let memory = Peaks::load((peak > 0).then_some(peak), f.next());
                // Recent CPU peaks, no longer used.
                f.next();
                let raised_peak = f.next().and_then(|field| {
                    let (peak, remaining) = field.split_once(',')?;
                    let peak = peak.parse::<u64>().ok()?;
                    let remaining = remaining.parse::<usize>().ok()?;
                    (peak > 0 && (1..=RECENT).contains(&remaining)).then_some((peak, remaining))
                });
                let runtime_ms = Peaks::load(runtime_ms, f.next());
                (memory.max().is_some() || runtime_ms.max().is_some()).then_some((
                    signature,
                    memory,
                    raised_peak,
                    seen,
                    runtime_ms,
                ))
            })();
            match entry {
                Some((signature, memory, raised_peak, seen, runtime_ms)) => {
                    sizes.clock += 1;
                    let stamp = sizes.clock;
                    sizes.entries.insert(
                        signature.to_string(),
                        Entry {
                            memory,
                            raised_peak,
                            seen,
                            runtime_ms,
                            stamp,
                        },
                    );
                }
                None => skipped += 1,
            }
        }
        sizes.evict();
        (sizes, skipped)
    }

    /// The file's text, least recently used first.
    pub fn render(&self) -> String {
        let mut rows: Vec<(&String, &Entry)> = self.entries.iter().collect();
        rows.sort_by_key(|(_, e)| e.stamp);
        rows.into_iter()
            .map(|(s, e)| {
                use std::fmt::Write as _;
                // The empty column is where learned CPU demand was.
                let mut line = format!("{s}\t{}\t{}\t\t", e.memory_peak().unwrap_or(0), e.seen);
                if let Some(ms) = e.runtime_ms.max() {
                    let _ = write!(line, "{ms}");
                }
                e.memory.append(&mut line);
                // Where the recent CPU peaks were, then the raised peak, written empty when
                // there is none so the recent runtimes keep the last column.
                line.push_str("\t\t");
                if let Some((peak, remaining)) = e.raised_peak {
                    let _ = write!(line, "{peak},{remaining}");
                }
                e.runtime_ms.append(&mut line);
                line.push('\n');
                line
            })
            .collect()
    }

    /// The expected peak of a command of this signature, if one has been seen.
    pub fn get(&self, signature: &str) -> Option<u64> {
        self.demand(signature).bytes
    }

    /// A labeled job without its own profile borrows its repository's shared one, else the
    /// bare command's. The queue lets a borrowed peak lower the cold default, never raise it.
    pub fn demand(&self, signature: &str) -> Demand {
        let (entry, borrowed) = match self.entries.get(signature) {
            Some(own) => (Some(own), false),
            None => {
                let mut buffer = [0; MAX_SIGNATURE];
                let shared = wire::repository_signature(signature, &mut buffer)
                    .and_then(|key| self.entries.get(key))
                    .or_else(|| self.entries.get(wire::legacy_signature(signature)?));
                (shared, true)
            }
        };
        entry.map_or(Demand::default(), |e| Demand {
            bytes: e.memory_peak(),
            runtime_ms: e.runtime_ms.max(),
            borrowed,
        })
    }

    /// Folds in one observed peak. A peak of zero (the command ended before it was ever
    /// measured) says nothing and is ignored.
    pub fn record(&mut self, signature: &str, peak: u64) {
        self.record_usage(signature, peak, None);
    }

    pub(crate) fn record_usage(&mut self, signature: &str, peak: u64, runtime_ms: Option<u64>) {
        // A zero runtime says nothing, as the file has always read it.
        let runtime_ms = runtime_ms.filter(|&ms| ms > 0);
        if (peak == 0 && runtime_ms.is_none()) || signature.is_empty() {
            return;
        }
        self.record_key(signature, peak, runtime_ms);
        let mut buffer = [0; MAX_SIGNATURE];
        if let Some(shared) = wire::repository_signature(signature, &mut buffer) {
            self.record_key(shared, peak, runtime_ms);
        }
        // Refresh both keys before choosing an entry to evict.
        self.evict();
    }

    /// An incomplete run can only raise an existing peak. Keep it outside the successful
    /// sample window so only later successful runs can age either estimate out.
    pub(crate) fn raise_peak(&mut self, signature: &str, peak: u64) -> bool {
        let mut buffer = [0; MAX_SIGNATURE];
        let shared = wire::repository_signature(signature, &mut buffer);
        let mut changed = false;
        for key in std::iter::once(signature).chain(shared) {
            if let Some(entry) = self.entries.get_mut(key)
                && entry.memory_peak().is_some_and(|previous| peak > previous)
            {
                entry.raised_peak = Some((peak, RECENT));
                self.clock += 1;
                entry.stamp = self.clock;
                changed = true;
            }
        }
        changed
    }

    fn record_key(&mut self, signature: &str, peak: u64, runtime_ms: Option<u64>) {
        self.clock += 1;
        let stamp = self.clock;
        match self.entries.get_mut(signature) {
            Some(e) => {
                if peak > 0 {
                    e.memory.record(peak);
                    e.raised_peak = e.raised_peak.and_then(|(peak, remaining)| {
                        (remaining > 1).then_some((peak, remaining - 1))
                    });
                }
                e.seen = e.seen.saturating_add(1);
                if let Some(ms) = runtime_ms {
                    e.runtime_ms.record(ms);
                }
                e.stamp = stamp;
            }
            None => {
                self.entries.insert(
                    signature.to_string(),
                    Entry {
                        memory: Peaks::load((peak > 0).then_some(peak), None),
                        raised_peak: None,
                        seen: 1,
                        runtime_ms: Peaks::load(runtime_ms, None),
                        stamp,
                    },
                );
            }
        }
    }

    fn evict(&mut self) {
        while self.entries.len() > MAX_SIGNATURES {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.stamp)
                .map(|(s, _)| s.clone())
            else {
                return;
            };
            self.entries.remove(&oldest);
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    #[test]
    fn the_largest_of_five_recent_peaks_survives_restart_then_ages_out() {
        let mut sizes = Sizes::default();
        sizes.record("tsc", 20 * GIB);
        for _ in 0..4 {
            sizes.record("tsc", 10 * GIB);
        }
        assert_eq!(sizes.get("tsc"), Some(20 * GIB));
        let (mut sizes, skipped) = Sizes::parse(&sizes.render());
        assert_eq!(skipped, 0);
        assert_eq!(sizes.get("tsc"), Some(20 * GIB));
        sizes.record("tsc", 10 * GIB);
        assert_eq!(sizes.get("tsc"), Some(10 * GIB));
    }

    #[test]
    fn a_raised_peak_survives_restart_and_only_successful_samples_age_it_out() {
        let mut sizes = Sizes::default();
        sizes.record("tsc", 20 * GIB);
        assert!(sizes.raise_peak("tsc", 30 * GIB));
        sizes.record("tsc", 10 * GIB);
        let (mut sizes, skipped) = Sizes::parse(&sizes.render());
        assert_eq!(skipped, 0);
        for _ in 0..3 {
            assert!(!sizes.raise_peak("tsc", 25 * GIB));
            sizes.record("tsc", 10 * GIB);
        }
        assert_eq!(sizes.get("tsc"), Some(30 * GIB));
        sizes.record("tsc", 10 * GIB);
        assert_eq!(sizes.get("tsc"), Some(10 * GIB));
    }

    /// The runtime estimate follows recent successful runs: a slow outlier stays through a
    /// restart, then ages out after five newer runs. A raised peak or a memory-only
    /// observation leaves the runtime window alone; that the broker records no runtime for a
    /// run that did not succeed is covered in broker.rs.
    #[test]
    fn the_longest_of_five_recent_runtimes_survives_restart_then_ages_out() {
        let runtime = |sizes: &Sizes| sizes.demand("gate").runtime_ms;
        let mut sizes = Sizes::default();
        sizes.record_usage("gate", GIB, Some(327_000));
        for _ in 0..4 {
            sizes.record_usage("gate", GIB, Some(158_000));
        }
        // An incomplete run reaches the table only as a raised peak.
        assert!(sizes.raise_peak("gate", 2 * GIB));
        assert_eq!(runtime(&sizes), Some(327_000));
        let (mut sizes, skipped) = Sizes::parse(&sizes.render());
        assert_eq!(skipped, 0);
        assert_eq!(runtime(&sizes), Some(327_000));
        sizes.record_usage("gate", GIB, Some(158_000));
        assert_eq!(runtime(&sizes), Some(158_000));
        // A memory-only observation leaves the runtime window where it was.
        sizes.record("gate", GIB);
        assert_eq!(
            sizes.render().lines().next().unwrap().split('\t').nth(8),
            Some("158000,158000,158000,158000,158000")
        );
    }

    /// A row written before the recent-runtimes column loads its one runtime as one sample,
    /// which the next five runtimes replace; the extended row round-trips unchanged.
    #[test]
    fn an_older_rows_runtime_becomes_one_sample_and_the_new_row_round_trips() {
        let old = "gate\t2147483648\t3\t\t404000\t2147483648\t\t3221225472,2\n";
        let (mut sizes, skipped) = Sizes::parse(old);
        assert_eq!(skipped, 0);
        assert_eq!(sizes.demand("gate").runtime_ms, Some(404_000));
        assert_eq!(sizes.get("gate"), Some(3 * GIB));
        for _ in 0..4 {
            sizes.record_usage("gate", 2 * GIB, Some(245_000));
        }
        assert_eq!(sizes.demand("gate").runtime_ms, Some(404_000));
        let text = sizes.render();
        assert_eq!(
            text.lines().next().unwrap().split('\t').nth(8),
            Some("404000,245000,245000,245000,245000")
        );
        let (mut again, skipped) = Sizes::parse(&text);
        assert_eq!((skipped, again.render()), (0, text));
        again.record_usage("gate", 2 * GIB, Some(245_000));
        assert_eq!(again.demand("gate").runtime_ms, Some(245_000));
    }

    #[test]
    fn repository_profiles_round_trip_and_older_command_profiles_still_load() {
        let (mut sizes, skipped) = Sizes::parse("cargo build\t21474836480\t1\t8000\n");
        assert_eq!(skipped, 0);
        let argv = ["cargo".into(), "build".into()];
        let key = crate::wire::signature(&argv, Some("repo: my build"));
        let other = crate::wire::signature(&argv, Some("repo: other build"));
        let unscoped = crate::wire::signature(&argv, Some("my build"));
        for key in [&key, &other, &unscoped] {
            assert_eq!(sizes.get(key), Some(20 * GIB));
        }
        sizes.record(&key, 24 * GIB);

        let text = sizes.render();
        let (again, skipped) = Sizes::parse(&text);
        assert_eq!(skipped, 0);
        assert_eq!(again.len(), 3);
        assert_eq!(again.render(), text);
        for key in [&key, &other] {
            assert_eq!(again.get(key), Some(24 * GIB));
        }
        assert_eq!(again.get(&unscoped), Some(20 * GIB));
        assert_eq!(again.get("cargo build"), Some(20 * GIB));
    }

    /// 1000 signatures are kept, the ones used longest ago dropped first, and a signature
    /// observed again counts as used.
    #[test]
    fn the_least_recently_used_signature_is_dropped_past_a_thousand() {
        let mut sizes = Sizes::default();
        for n in 0..MAX_SIGNATURES {
            sizes.record(&format!("cmd {n}"), GIB);
        }
        let argv = ["cmd".into(), "0".into()];
        let labeled = crate::wire::signature(&argv, Some("repo: one more"));
        let sibling = crate::wire::signature(&argv, Some("repo: another"));
        sizes.record(&labeled, 2 * GIB);
        assert_eq!(sizes.len(), MAX_SIGNATURES);
        assert!(sizes.get("cmd 0").is_none());
        assert!(sizes.get("cmd 1").is_none());
        assert_eq!(sizes.get("cmd 2"), Some(GIB));
        assert_eq!(sizes.get(&sibling), Some(2 * GIB));
        sizes.record("cmd 2", GIB);
        sizes.record("new", GIB);
        assert_eq!(sizes.len(), MAX_SIGNATURES);
        assert_eq!(sizes.get("cmd 2"), Some(GIB), "recently used, kept");
        assert!(sizes.get("cmd 3").is_none(), "least recently used, dropped");
    }

    /// The file keeps the order of use, a damaged line costs only itself, and a table
    /// longer than the cap is cut at the least recently used end.
    #[test]
    fn the_file_round_trips_and_a_damaged_line_costs_only_itself() {
        let mut sizes = Sizes::default();
        sizes.record("a", GIB);
        sizes.record_usage("b b", 2 * GIB, Some(750));
        sizes.record("a", 3 * GIB);
        let text = sizes.render();
        assert_eq!(text.lines().next().unwrap().split('\t').next(), Some("b b"));
        let (again, skipped) = Sizes::parse(&text);
        assert_eq!(
            (skipped, again.get("a"), again.get("b b")),
            (0, sizes.get("a"), sizes.get("b b"))
        );
        assert_eq!(again.render(), text);
        assert_eq!(again.demand("b b").runtime_ms, Some(750));

        // A file from when CPU demand was learned: its CPU columns are read past.
        let (old, skipped) = Sizes::parse("b b\t2147483648\t3\t6200\t750\t2147483648\t6200,4000\n");
        assert_eq!(skipped, 0);
        let demand = old.demand("b b");
        assert_eq!(
            (demand.bytes, demand.runtime_ms),
            (Some(2 * GIB), Some(750))
        );

        let (damaged, skipped) =
            Sizes::parse("good\t5\t1\nnot a row\nzero\t0\t1\n\tmissing\t1\nalso good\t6\t2\n");
        assert_eq!((skipped, damaged.len()), (3, 2));

        let long: String = (0..MAX_SIGNATURES + 5)
            .map(|n| format!("c{n}\t1\t1\n"))
            .collect();
        let (cut, _) = Sizes::parse(&long);
        assert_eq!(cut.len(), MAX_SIGNATURES);
        assert!(cut.get("c0").is_none() && cut.get("c1004").is_some());
    }
}
