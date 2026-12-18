<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/logo-light.svg">
    <img alt="membrake logo: a memory chip gripped by a brake caliper" src="assets/logo-light.svg" width="128" height="128">
  </picture>
</p>

<h1 align="center">membrake</h1>

<p align="center">
  <b>A memory brake and queue for macOS.</b><br>
  Queues heavy dev and coding-agent jobs until there is memory for them, freezes runaway ones
  before your Mac freezes, and kills admitted jobs only at the cliff.
</p>

<p align="center">
  <a href="https://github.com/DivMode/membrake/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/DivMode/membrake/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-blue.svg"></a>
  <img alt="macOS on Apple Silicon" src="https://img.shields.io/badge/macOS-Apple%20Silicon-black?logo=apple">
  <a href="https://builtwithnix.org"><img alt="Built with Nix" src="https://img.shields.io/badge/built%20with-nix-5277C3?logo=nixos&logoColor=white"></a>
</p>

<p align="center">
  <img alt="membrake status, then a replay of a simulated crunch, which shows the brake: four agent type-checks are frozen while a CI shard keeps running, resumed one at a time when memory recovers, and a runaway release build is frozen before it reaches the kill line. The queue, which keeps such jobs waiting until there is memory for them, is described below" src="assets/demo.gif" width="85%">
</p>

---

## In plain words

**membrake never limits how much memory a job uses.** A test run that needs 3 GB
uses 3 GB, and a build that needs 30 GB uses 30 GB. Memory stays fully dynamic.

membrake makes two decisions:

1. **When a job starts.** This applies only to the heavy commands you run through
   `membrake exec`. If there is room, the job starts at once. If the Mac is nearly
   full, it waits until something finishes.
2. **Whether to pause a job.** If the Mac is about to start swapping anyway, it
   pauses a heavy job in place (nothing is lost) and resumes it when memory frees
   up. It never pauses apps, system processes, coding agents or terminals; see
   [What it never touches](#what-it-never-touches).

### The life of a job

```mermaid
flowchart TD
    A["You or an agent run<br/>membrake exec -- bun test"] --> B{"Is there room<br/>for its estimate?"}
    B -- yes --> C["Starts now"]
    B -- no --> W["Waits in line"]
    W -->|"something finishes"| B
    C --> R["Runs and uses as much<br/>memory as it needs"]
    R -->|"measured every second"| T{"Is the Mac about<br/>to start swapping?"}
    T -- no --> R
    T -- yes --> P["Paused in place<br/>(nothing is lost)"]
    P -->|"memory frees up,<br/>or 15 minutes pass"| R
    R --> D["Finishes"]
    D --> H["Its peak memory is saved<br/>for the next time it runs"]
```

### The estimate is a guess, not a limit

To decide whether there is room *before* a job starts, membrake needs a guess
of how big the job will get. That guess is the job's **estimate**. It only
decides when the job starts. Once the job is running, membrake measures what
it really uses, every second, and works with that.

```mermaid
flowchart TD
    J["A job asks to start"] --> O{"Has this exact job<br/>run before?"}
    O -- yes --> L["Estimate = its own<br/>biggest recent peak + 10%"]
    O -- no --> S{"Has the same command run<br/>in the same repository?"}
    S -- yes --> M["Estimate = that history,<br/>but never above the default"]
    S -- no --> N["Estimate = the default<br/>(about 7 GB on a 96 GB Mac)"]
```

- **A job membrake has seen before** gets its own biggest peak from its last
  five runs, plus a 10% margin.
- **A brand-new job** gets the default: the larger of 4 GB and one eighth of
  60% of RAM (or of the current cap, if lower). On a 96 GB Mac that is about
  7 GB. A successful run with a measured peak gives the next request a
  size estimate.
- **A new job name for a familiar command** (coding agents invent a new label
  for nearly every run) can borrow the history of the same command in the same
  repository, but only to *lower* its estimate below the default, never to
  raise it. Otherwise a quick 3 GB check would borrow a full 20 GB test suite's
  peak and wait for room it never needs. That happened, and it is why this
  rule exists.

### What happens when a guess is wrong

| The guess was… | What happens |
|---|---|
| **Too small** (job needs 20 GB, guess was 7 GB) | The job still gets all 20 GB. If that pushes the Mac toward swapping, jobs that outgrew their guess (and heavy jobs started outside the queue) are paused before jobs that stayed within theirs, and they resume when memory frees up. |
| **Too big** (job needs 3 GB, guess was 7 GB) | The job only starts a little later than it could have. After this run its own history is right. |

### Why not just start everything and use all the RAM?

Because RAM is not all yours. macOS itself, the GPU, the memory compressor and
the file cache live in the same RAM. Past a certain point, macOS starts moving
memory to disk (swapping), and then *everything* slows down, your apps included.

membrake stops **starting** new jobs at that point. Jobs already running
keep growing as they need. On a 96 GB Mac that point measured like this, over
two days of once-a-second samples:

| Memory still available | How often swap grew |
|---|---|
| 40% and more | almost never (about 0.1% of seconds) |
| 38–39% | never |
| 37% | 2% of seconds |
| 36% | 20% of seconds |
| 35% | 75% of seconds, at 245 MB/s |

So the physical start line sits at 60% of RAM in wired and compressed memory
(40% available), just before swapping begins. Because macOS compresses idle
anonymous pages before swapping, the queue translates that physical budget into
the logical anonymous memory that fits inside it (using live wired memory,
XNU's protected file-cache share and the compressor's live in-RAM ratio). If a
workload still reaches tight memory, the learned cap steps down and the brake
acts as the backstop. Starting everything at once with no line at all is how
the Mac in [Why](#why) ended up swapping 75 GB and needing a restart.

```mermaid
flowchart LR
    A["0%"] --- B["Room for new jobs"] --- C["60% in use:<br/>new jobs wait"] --- D["~63%: macOS<br/>starts swapping"] --- E["Running jobs<br/>get paused"]
```

### Where the history lives

membrake is written in Rust. Job histories live in memory, in a hash map, so a
lookup takes well under a microsecond and never touches the disk. A
background thread copies them to `/var/db/membrake/sizes.tsv` (up to 1,000
jobs, about 100 KB) whenever a job finishes and its history changed, so they
survive a restart. Each line is a job name, its command, and the peaks of its
last five runs.

### Is anything ever killed?

A job started through `membrake exec` is only ever paused, never killed,
unless the Mac is about to crash (the compressor at 92% or less than 2 GB of
swap space left). Heavy processes started *outside* the queue can be stopped
sooner, because nothing else is holding them back. The details are in
[How it works](#how-it-works).

## Why

Run enough parallel work on a Mac and it stops responding. Not slowly: the
cursor freezes, apps beachball, and eventually the only way out is the power
button.

We hit this on a 96 GB Mac Studio running ten coding-agent sessions and four
self-hosted CI runners. Between them they started **31 TypeScript type-checkers,
8 linters and 92 Node processes at once**. macOS compressed what it could,
swapped 75 GB to disk, and then started killing processes to survive. Its own
crash reports show exactly what it chose:

| Killed by macOS | Not killed |
|---|---|
| **2,745 processes** in one event, every one an idle system service (keychain, iCloud, accounts, Do Not Disturb, …), reason `low-swap` | **All 131** type-checkers, linters and test workers that were eating the memory |

The Mac never recovered. It had to be restarted, and everything open was lost.

### Why macOS does that

macOS ranks processes into *jetsam bands*. When the memory compressor or swap
runs short, the kernel only kills processes in **band 0** (idle daemons). A
command you start from a terminal, or that a coding agent starts for you, sits
in band 180 and is never chosen, unless a single process holds more than half
of all compressed memory. A pool of thirty similar workers never qualifies.
Apple Silicon kernels also compile out thrashing detection.

Linux solved this years ago with [earlyoom](https://github.com/rfjakob/earlyoom)
and systemd-oomd. macOS ships nothing equivalent, and the obvious knobs don't
help:

- **`nice`, QoS classes, `taskpolicy`** order the CPU, not memory.
- **The memory-pressure level** (Activity Monitor's green/yellow/red) ignores
  swap. It can read *normal* while the machine is thrashing.
- **`ulimit` RSS limits** are not enforced on macOS.
- **A fixed concurrency cap** wastes memory when the machine is idle and still
  swaps when the jobs are bigger than you guessed.

## How it works

membrake is a small daemon that samples the kernel once a second. It is a queue
and a brake, working from the same view of memory:

- **The queue** keeps heavy commands from starting into a Mac that has no room for
  them. Run a type-check, a test run or a build as `membrake exec -- <command>`
  and it waits in line until there is memory for it, then starts. Admission is by
  memory, not by a fixed count. See [Queue](#queue-membrake-exec).
- **The brake** deals with memory that runs short all the same: it freezes runaway
  jobs before the Mac freezes. Only the cliff's immediate thresholds can kill
  admitted jobs.

They are one ordered system: while the brake holds a frozen job the queue admits
nothing, so frozen work comes back before new work starts.

Both act on **jobs**: process groups, which is how shells and coding agents start
every command. A type-check, a test run or a build, with all its workers, is one
job. The rest of this section is the brake.

```mermaid
stateDiagram-v2
    direction LR
    Running --> Frozen: measured pressure persists
    Frozen --> Running: five calm readings without sustained freeze pressure, or 15 minutes (admitted only)
    Frozen --> Killed: sustained pressure (unqueued only), or the cliff
    Running --> Killed: the cliff, or sustained pressure (unqueued only)
```

1. **Freeze.** With tight memory, two readings at 60% compressor occupancy or
   swap headroom below 16 GB (or RAM on smaller Macs) can freeze an eligible runaway. At this tier the
   brake ranks only groups it can still freeze. If there is no eligible runaway
   and the brake holds none and has resumed none for being overdue (step 2), it
   logs once. At 85%
   occupancy, below 4 GB of swap headroom, or with sustained critical kernel pressure, the brake
   can freeze eligible groups in the highest-priority class during the settle
   period. At the kill tiers, frozen groups still count when choosing which
   class to act on.
2. **Resume.** Five calm readings resume the first group. An isolated pressure
   reading pauses the count. Sustained pressure that fully trips a freeze arm
   resets it. Subsequent groups resume oldest first, spaced by the settle period.
   An admitted job frozen for 15 minutes while a freeze arm stays fully tripped
   is resumed instead (its frozen memory can be what keeps the pressure up, and
   an admitted job is killed only at the cliff). This waits while a kill arm has
   fired, and an eligible runaway still running is frozen first. The freeze tier
   then leaves the job running until freeze pressure drains or its reservation
   ends; the kill tiers still act on it.
   The queue's low-memory admission gate still applies. While a command is
   frozen, its `membrake exec` client keeps waiting for it to exit, including
   when the client was started with `--reap`.
3. **Kill.** At sustained measured kill pressure the brake can send
   `SIGTERM` with up to 5 s of grace (`--term-seconds`) before `SIGKILL` to an
   unqueued job.
   With tight memory and occupancy at 92% or swap headroom below 2 GB,
   it sends `SIGKILL` immediately and admitted jobs are eligible. A frozen
   unqueued job can trigger an overdue kill after 15 minutes of freezing once
   a freeze arm fully trips, bypassing the settle period.
   The same victim ranking applies among eligible groups. After the `SIGTERM`
   grace period, the brake checks the kill thresholds that fired, or the freeze
   tier for an overdue kill. If the triggering pressure has cleared, the brake
   leaves the group running and logs the abandoned kill.

The first victim class includes unqueued heavy groups and jobs that exceed
a learned reservation. The brake ranks by excess bytes and counts the full
group footprint as excess for unqueued groups. Waiting and relaying
`membrake exec` clients contribute no bytes to the victim ranking or the
`--min-job-gb` threshold. A group needs a positive footprint to be eligible,
even with `--min-job-gb 0`.
For a learned reservation, each covered group's limit is the starting reservation
minus the other covered groups' combined footprint in the brake's scan, with a
floor of zero.
Cold jobs above their starting reservation rank next.
Jobs within their effective limit are eligible only at the cliff and rank last,
newest first. The samples log records these limits for replay.

### What it watches

| Signal | Source | Use |
|---|---|---|
| Compressor occupancy | `vm.compressor.segment.*`, `vm.compressor.pages_compressed*` | Freeze and kill thresholds |
| Swap headroom | `statfs` on the swap volume, `vm.swapusage` | Freeze and kill thresholds |
| Free memory | `kern.memorystatus_level` | Gates compressor and swap thresholds |
| Pressure level | `kern.memorystatus_vm_pressure_level` | Sustained critical pressure can trigger a kill |
| Anonymous & wired memory | `host_statistics64` (`HOST_VM_INFO64`) | Queue background accounting and compression-aware cap |

### What it never touches

- Apps, app extensions and XPC services (anything inside a `.app`, `.appex` or `.xpc` bundle).
- System processes and system users (a uid below 500, unless you name the
  account with `--include-user`).
- Groups that mix users, or include a system user's process (a `sudo` inside
  a build, say).
- The coding agents themselves (`claude`, `codex`), terminals and multiplexers.
  Any process in a group counts, judged by its name, its path and its complete
  command line, so an agent run by an interpreter (`node …/codex`) protects the
  shell-led group it is part of.
- Anything it cannot inspect in full. A group with a process whose owner, path
  or arguments cannot be read is left alone.
- Users you protect with `--protect-user` (for example your CI runner account)
  are exempt from freezes and kills. That exemption takes priority even when
  a protected job is the runaway. At the cliff, the brake may act on a healthy
  unprotected job while a protected runaway remains active.

Eligibility is checked again on the group as it is, not only when it was
scanned: after the record of a stop is written and just before the `SIGSTOP`,
whether it starts a freeze or a kill, and before every later pass of signals
(`SIGTERM`, each round of `SIGKILL`). A job that has become ineligible since (it
started an agent, say, or a helper from another user joined it) is not stopped
or killed, and is continued if it was frozen.

### Built to be trusted

- A process that is not on disk is never stopped. `SIGSTOP` goes to each member of a
  job by its own pid, after its pid and start time are written to the state file and
  flushed, the first stop of a kill included; the group is then looked at again, and
  a member that was born while the others were being stopped is written down, then
  stopped, and so on until a look finds none (at most 16 passes; a group that is
  still growing after that keeps what is stopped recorded and is not chased any
  further). So a crash at any moment leaves every stopped process in the file, and the
  next run resumes it from the file alone. If a write fails, the members that could
  not be written down are not stopped, and are written down and stopped on a later
  sample. If membrake stops, crashes, panics or restarts, it resumes every job it
  stopped before doing anything else, and it resumes everything if it ever loses
  sight of memory for a minute. After a panic every record the loop still held, not
  only the unfinished ones, is continued first, from memory, before the state
  directory is touched at all, whatever state it is in; the records the state file has
  besides are continued after that.
- A job's record is dropped only once the job is confirmed gone or `SIGCONT`
  has been sent, and every process the record lists is gone or running: a member
  that left the group (`setpgid`, `setsid`) before it was stopped is stopped
  outside it, so each listed process also gets its own `SIGCONT`, wherever its group
  is now, while its start time is still the recorded one. A resume that fails, a
  listed process that is still stopped, or a job that cannot be inspected leaves
  the record and is tried again on every sample until it works.
- Before every signal it looks at the group again and checks it is still the
  one it chose: the leader's pid and start time; or, if the leader is gone, a
  process the stop was sent to (the record lists every member's pid and start
  time, the ones born between the scan and the stop included) or a member older
  than the scan. Whose child a process is does not count: a process that left the
  group can start a new one that is given the old group's pid. A recycled process
  group has none of these and a running one is never signalled. A group that none
  of this recognises but in which a member is stopped is not treated as gone either:
  the record stays, nothing is signalled, and it is looked at again on every
  sample, because the stopped members may be the ones membrake stopped.
  `SIGKILL` goes to each member by its own pid after its start time is read
  again, and so does `SIGSTOP`. macOS has no `pidfd`, so a few microseconds between
  that last look and the signal remain, and a member that forks in the moment its
  `SIGSTOP` takes to take effect is found by the next look, while one that forks after
  the last look is neither recorded nor stopped.
- A flag that no longer parses, or an account that was deleted, stops the daemon
  only after it has resumed what a previous run froze.
- All of a sample's signals go out before anything is logged. Everything the
  daemon writes for people goes through a bounded queue to a thread of its own:
  events to a logger thread, `samples.tsv` to a thread that writes samples,
  the queue's `queue.tsv`, `sizes.tsv` and `cap.tsv` to a third, and the optional
  queue trace to its own writer. If a disk stalls what does
  not fit is dropped and counted, and the count is logged when the thread
  catches up, so a stuck file never delays a freeze, a kill, a sample or a
  client, and holds up only the thread that writes it. A queue file that could
  not be written is not forgotten: the thread keeps the latest snapshot and
  writes it again every 5 s, and whenever it is given a newer one, until a write
  works. The sampling thread writes one file itself: the state file that lists
  the frozen jobs, flushed to disk before a `SIGSTOP` and when a record is
  dropped, which is what lets a restart resume them. The queue's socket thread
  writes none. The daemon reads `sizes.tsv` and `cap.tsv` at start-up and removes
  the socket at shutdown. Events are copied to stdout only when it is a
  terminal. Under launchd stdout is a file that `newsyslog` cannot rotate, and
  `events.log` has them all.
- Timers run on awake time, so a lid-close never makes a job look "frozen too
  long".
- `--dry-run` logs every decision and sends no signals.
- One kill in flight at a time, then a settle period before the next decision.
- The quiet sampling path (read the kernel, decide, look at each frozen job,
  record, serve the queue) does not allocate once it is warm; tests prove it
  with no job, with a frozen, recorded one, and with the queue serving one
  running command and one waiting client. Acting does allocate (scanning the
  process table, signalling, logging an event, writing a changed status file).
  The sampling thread refreshes verified group identities and reservations
  before choosing a victim. The daemon lifts itself out of jetsam band 0 so
  macOS can't kill the guard first.
- A running daemon tells waiting clients where they stand at least every 5 s
  while it is scheduling. The broker accepts connections in batches and keeps
  waiting and admitted clients connected. A record for a frozen group the brake
  cannot resolve holds the queue for 300 s in total and remains recorded for
  subsequent retries.
- Samples and events are recorded (a stalled disk drops what does not fit, and
  the log says how many), including the six `host_statistics64` VM counter
  columns (`wired`, `internal`, `external`, `comp_occ`, `comp_uncomp`,
  `comp_swapped`) in `samples.tsv`, and `membrake replay` runs a recording
  back through the policy, which is how the policy is tested.
- `membrake run --queue-trace` adds `queue-trace.tsv` beside `samples.tsv`.
  It writes one row after each queue sample with running or waiting requests.
  The tab-separated header is `time`, `uptime`, `background`, `cap`, `running`.
  The first two columns match the Unix time and engine uptime in `samples.tsv`
  (seconds). The next two give the rolling background and cap used for admission
  on that tick. All memory figures are bytes.

  The last column holds one `id:session:need:footprint:charge` entry per running
  job, separated by semicolons. It is empty when every request is waiting.
  `id` is the daemon's request number: unique while the daemon runs, so it keeps
  concurrent jobs of one session apart. `session` is the number in the
  `events.log` admission line. `need` is the
  original reservation, `footprint` the last observed usage (0 until measured),
  and `charge` the current reservation used to decide what else fits. The trace
  contains no labels or commands. Like `samples.tsv`, it rotates at 32 MiB and
  keeps one previous file (`queue-trace.tsv.1`). At 300 bytes per row and one
  sample per second, each file holds about 31 hours of active queue time.

## Compared with

| | Queues new jobs by memory | Freezes before killing | Acts on whole jobs | Watches the compressor | Protects CI and apps | Language |
|---|:-:|:-:|:-:|:-:|:-:|---|
| **membrake** | ✅ | ✅ | ✅ | ✅ | ✅ | Rust |
| [oomguard](https://github.com/trentshaines/oomguard) | ❌ | ❌ (stops only to kill) | ✅ | ✅ | ⚠️ (terminals by name) | Swift |
| [earlyoom-rs-mac](https://github.com/haydenflinner/earlyoom-rs-mac) | ❌ | ❌ | ❌ (largest process) | ❌ (pressure level) | ❌ | Rust |
| [macos-oom-guard](https://github.com/fl4p/macos-oom-guard) | ❌ | ❌ | ⚠️ (after a respawn) | ❌ (`memorystatus_level`) | ✅ | Python |
| Fixed concurrency queue (`sem`, slots) | ⚠️ (by count, not by memory) | — | — | ❌ | — | — |
| [Buck2](https://github.com/facebook/buck2) (a build system) | ✅ (its own builds only) | — | — | — | — | Rust |

None of the Mac memory tools above queues new jobs by memory; they act once memory
has run short. Buck2 does, inside its own builds (its local resource control, which
membrake's queue is ported from); it knows nothing of the commands you start
outside it.

## Install

> **Status: early.** membrake is new. Run it with `--dry-run` for a while and
> read `/var/log/membrake/events.log` before letting it send signals.

### Nix

```sh
nix run github:DivMode/membrake -- status
```

Add `github:DivMode/membrake` as a flake input and use
`inputs.membrake.packages.aarch64-darwin.default`.

### From source

```sh
cargo install --git https://github.com/DivMode/membrake
```

### Run it as a LaunchDaemon

membrake needs root to see and signal every user's jobs. An example daemon
definition is in [`contrib/dev.membrake.plist`](contrib/dev.membrake.plist):

```sh
sudo cp contrib/dev.membrake.plist /Library/LaunchDaemons/
sudo launchctl bootstrap system /Library/LaunchDaemons/dev.membrake.plist
```

## Usage

```sh
membrake status                # live signals, frozen jobs, the queue, the next candidates
membrake run --dry-run         # watch decisions without sending any signal
membrake run                   # the daemon
membrake exec -- bun run test  # start a command when there is memory for it
membrake replay samples.tsv    # run a recording back through the policy
```

| Flag | Default | Meaning |
|---|---|---|
| `--protect-user NAME` | — | Exempt this user's jobs from freezes and kills (repeatable) |
| `--include-user NAME` | — | Treat this system account's jobs (uid below 500) as eligible (repeatable) |
| `--prefer REGEX` | — | Prefer matching jobs when victim class and excess are tied |
| `--never REGEX` | agents, terminals | Never touch matching jobs (adds to the built-in list) |
| `--min-job-gb GB` | `1` | Ignore jobs smaller than this |
| `--settle-seconds S` | `10` | Spacing between freezes, resumes and kills |
| `--max-freeze-minutes M` | `15` | Allow an overdue kill of an unqueued job, or the resume of an admitted one, once a freeze arm fully trips |
| `--term-seconds S` | `5` | Grace between `SIGTERM` and `SIGKILL` (none at the cliff) |
| `--on-event CMD` | — | Run on every freeze, resume and kill, with `MEMBRAKE_*` variables |
| `--state-dir DIR` | `/var/db/membrake` | Records of frozen jobs and the queue's `queue.tsv`, `sizes.tsv` and `cap.tsv` |
| `--socket PATH` | `/var/run/membrake.sock` | Where [`membrake exec`](#queue-membrake-exec) asks for its turn (mode 0666) |
| `exec --class ci` | — | Put waiting CI jobs first under the same memory cap and report timings on stderr |
| `--log-dir DIR` | `/var/log/membrake` | `samples.tsv` and `events.log` (dry runs default to a `dry-run` subdirectory) |
| `--queue-trace` | off | Record each running job's admission charge in `queue-trace.tsv` |
| `--dry-run` | off | Decide and log, send nothing |

The demo above is `membrake replay assets/simulated-crunch.tsv`: a simulated
crunch, not a recording of a real machine, so you can run it yourself. It shows
the brake; the queue is `membrake exec`, below.

### Telling your agent

`--on-event` runs a command with `MEMBRAKE_EVENT`, `MEMBRAKE_PGID`,
`MEMBRAKE_BYTES`, `MEMBRAKE_COMMAND` and `MEMBRAKE_UID`, so you can notify
yourself or message the coding agent whose job was frozen.

## Queue (`membrake exec`)

The brake deals with memory that has already run short. The queue keeps heavy
commands from starting into a machine that has no room for them, so the brake
has less to do. Run a heavy command (a type-check, a test run, a build) as
`membrake exec -- <command>`. The daemon uses the command's estimated memory
to decide when to start it. It does not hold anything back for CPU: membrake
guards memory, and CPU contention alone never delays a command.

```sh
membrake exec -- bun run test
membrake exec --label "web types" -- tsc -p apps/web
```

Queue commands must run once. `membrake exec` refuses an explicit watch request
before asking the daemon for a turn: `--watch` (or `--watch=` anything but
`false`), `-w` for `vitest` and `tsc`, `vitest watch` or `vitest dev`, and
`cargo watch`. Prefer `vitest run` over relying on terminal detection.

Pass input to batch commands through a pipe or file. If standard input is
the caller's controlling terminal, the new process group would stop on its
first read (`SIGTTIN`). The launcher gives that child `/dev/null` as standard
input instead. Standard output and error keep their original destinations.
For a test server, keep its lifetime inside the test command or control it
with a pipe.

The command runs as it would anywhere else, at full speed (the caller's priority:
no `nice`, no QoS clamp), in a process group of its own, with its output and its exit code
(128 plus the signal if it died of one; 127 and 126 for a command that is not
found or cannot be run, as in a shell). `SIGINT`, `SIGTERM` and `SIGHUP` sent to
`membrake exec` go to the command. Meanwhile `membrake exec` prints one line to
stderr whenever its place in the queue changes:

```text
membrake: queued for memory (position 2, needs 1.0 GiB)
```

With `--class ci`, `membrake exec` also writes one timing line to stderr when
`wait4` returns usage for the admitted command, even on a nonzero exit.

```text
membrake: real 12.345s user 18.210s sys 0.432s
```

`real` is the elapsed time reported to the queue, from launch until exit or
timeout. It includes freezes and excludes queue waits and cleanup. `user` and
`sys` count CPU seconds in user and kernel mode for the command and the
descendants it waited for. Parallel work can use more CPU seconds than elapsed
seconds. Nested calls that share a turn print no separate timing line.

`--run-timeout <DURATION>` takes a positive whole number with an optional `s`,
`m` or `h` suffix (bare numbers are seconds), starts after launch, and pauses
while the command's leader is stopped. At the deadline check, a running command
is stopped with exit status 124 and an exited command keeps its status (checks
are up to 50 ms apart), while nested calls sharing the caller's group ignore the
limit.

### Stopping a job and what it leaves

`membrake exec` is the way to stop a job, so that nothing else has to search the
process table for it: signal the one `membrake exec` process you started, by the
pid you recorded when you started it, and `wait` for it. It passes the signal to
the command's whole process group.

When the command has exited, `membrake exec` looks at the group it created for it.
If anything is still running there, and the job was interrupted (a signal was
passed on, or the command died of one) or `--reap` was given, it sends the group
`SIGTERM`, then `SIGKILL` if anything is left 10 s later, repeated for up to 2 s
for anything forked meanwhile, and says in one line what happened, including
anything still left. It counts as stopped only when one kernel list of the
group's pids (`proc_listpgrppids`, taken under the kernel's process-list lock,
exited members included) holds nothing but the command's own, so a member that
forks and exits cannot hide its child. Stopping, once it starts, always goes the
whole way, whatever it can or cannot read. A group that keeps forking faster than
it is stopped may still outlast the 2 s of `SIGKILL`, and is then reported as
left. A command that leaves nothing pays one such call. Otherwise it leaves them and says that the group still has
processes: a command may start a server and mean to leave it up. `--reap` is for
a test batch or a build that should leave nothing behind. A leftover that is
stopped usually never gets that far: when the command exits its group is often
orphaned, and macOS sends the stopped members of an orphaned group `SIGHUP` and
`SIGCONT`. One that is not resumed, or that ignores `SIGHUP`, still gets
`SIGKILL` after the grace, which stops a stopped process too. The decision to
leave a group alone is made with `SIGINT`, `SIGTERM` and `SIGHUP` blocked, so one
that arrives while it is being made counts as an interruption.

It only ever signals the group it created for its command, whose number it got
from starting it, never one it looked up. That number cannot go to anyone else
meanwhile: the command's process leads the group, and `membrake exec` reaps it
only after the cleanup, while macOS keeps an unreaped process in the pid table
and in its group (XNU `forkproc` will not hand out a pid that a process or a
group still holds; both are released only at reap). A process that left the
group (`setsid`, `setpgid`, as some build daemons do) is not followed; such a
process is meant to outlive the command. A nested call that runs directly
(below) uses its existing process group. `--reap` applies when
`membrake exec` starts a group of its own.

This is the answer to nix-config issue 270: on 2026-11-11 a test script that searched
the process table for its own leftovers reached every process group on the machine.

### When a command starts

Requests are ordered by the time of their first connection attempt. A
reconnecting request keeps that timestamp. The scheduler uses the following
conditions:

- Reliable memory readings must be below the freeze tier, and the brake must
  hold no frozen job. With nothing running, the head can start even while
  memory is tight or its estimate exceeds the cap. While memory is tight with
  another job running, a request estimated below `--min-job-gb` may pass a held
  head if it fits the memory cap. An unresolved stop record
  holds admission for up to 300 s while the brake continues trying to resume it.
- `background + reserved + need < cap`. Background is the last 5 s of
  measured memory in use, less the admitted footprints measured with each
  reading. When `host_statistics64` VM counters are available, measured memory
  in use is total logical anonymous memory (`internal` non-purgeable pages plus
  uncompressed pages held in the compressor and swap), on the same uncompressed
  anonymous basis as `ri_phys_footprint` so admitted allocations do not distort
  the background estimate; otherwise it falls back to `kern.memorystatus_level`.
  Each running job initially holds the greater of its starting need
  and 110% of its largest observed footprint. After its peak plateaus,
  admission counts 110% of that footprint while the latest reading includes
  the job. A plateau requires at least 20 samples spanning 30 s or more with
  at most 5% growth in the observed peak. Once plateaued, if the job's
  rolling 20 s maximum footprint (at least 15 samples) drops more than 5%
  below its peak, its admission reservation decays smoothly over 15 s toward
  110% of that recent maximum, floored at 20% of the peak reservation. The
  brake's victim-ranking limit remains the starting reservation. If the
  plateaued peak grows by more than 5% within the window or since the
  discount began, or a decayed job's footprint regrows by more than 5% above
  its lowest decayed baseline, admission immediately restores the full
  reservation for at least 30 s. Cold siblings still use the rolling
  sample window.
  An unmeasured command reserves the greater of 4 GiB and one eighth of the
  smaller of the cap and 60% of RAM. For a signature without a profile, siblings wait until the first run
  records usage or a running sibling's observed peak plateaus. After a
  plateau, each new sibling reserves the greater of the cold default and
  110% of the largest peak observed among its running siblings.
  Other signatures can start or backfill when they fit. If the first command
  fails or its client disappears, the next sibling can take its turn. Learned
  commands start with 110% of their recent peak reserved. A labeled command
  without its own profile that borrows another one (see below) reserves the
  smaller of 110% of the borrowed peak and the cold default: the borrowed peak
  may come from a larger run of the same signature, such as a full suite
  where this label runs one test file. A borrowed reservation at the cold
  default counts as cold.

Use `membrake exec --class ci -- <command>` for CI jobs. Waiting CI jobs go
ahead of other waiting jobs. Within each class, requests that have waited
less than 60 s prefer the longest learned runtime first (LPT) to minimise
batch makespan, breaking ties by arrival time; once a request has waited
60 s it moves ahead of younger requests in strict FIFO order so shorter jobs
cannot starve. The memory cap and the admission rules below apply equally to
both classes, so another job can still backfill around a CI head.

Requests waiting for the first run's measurement yield their turn. In calm
memory, if a head without a learned runtime is waiting to fit and has waited
less than 60 s, requests behind it that fit can start in queue order. A head
with a learned runtime, or any head that has waited 60 s, gets EASY backfill
protection. When the scheduler can predict the head's start, a job behind it
must fit now and meet one of these conditions.

- Its learned runtime plus a margin of 25% or 250 ms (whichever is greater)
  puts its predicted completion at or before the head's earliest start.
- It has a measured size below the cold default or a size learned directly
  for this command, and still fits under the cap alongside the head and
  the reservations held at that start.
- It has no memory or runtime history, has waited at least 60 seconds and
  fits at its full estimate alongside the head and those reservations.
  This exception requires a calm sample no more than 2.5 seconds old. Only
  one job at a time can use it. A job with a large borrowed peak cannot.

Jobs with no learned runtime or past their expected end count as still
held, and so do earlier backfills for the same head
unless their margined runtime finishes by then. That check uses the background
memory measured now; if background use rises before the head's start, the head
waits for the next completion.
If no credible completion gives the head a start time, a backfill must fit the
current memory reservations and leave room for the head. When deciding which running
jobs could share that room with the head, the scheduler uses the smaller of
110% of each job's measured peak and its current reservation. It budgets the
current charge for each of those jobs.

A head whose memory need meets or exceeds the current cap holds an exclusive
turn. It can start on its own when the queue's running list is empty and memory
pressure permits a start. It can start beside running jobs when a fresh, calm
reading shows that background memory plus their reservations plus its own need
stays below the cap ceiling, the same ceiling as cap probes. After
holding the turn for ten minutes it can also start on a fresh, calm reading
if the running jobs' reservations plus its own need stay below the engine's tight
line (without compression credit, and capped by uncompressed room when wired memory
is high).
The brake still monitors measured pressure. Requests behind the head wait
until the exclusive job finishes.

The default cap is the ceiling derived from the engine's tight line (`100 -
tight_level` percent of RAM, 60% with the default policy). When VM counters are
available, that ceiling is expressed in logical anonymous bytes: uncompressed
room above `max(tight_line, wired)` after reserving XNU's `10/27` (~37%)
protected file-cache share of available memory, plus the compressor budget
(`tight_line - wired`, floored at zero) scaled by the live in-RAM compression
ratio (excluding swapped pages, clamped to 1.0x–2.0x, or 1.5x when less than
1 GiB is compressed). Without VM counters, the ceiling is the tight line itself
(60% of RAM). The daemon saves a lowered learned cap, its timestamp, the RAM
size and (for VM-based caps) the `vm` basis in `cap.tsv`, and removes `cap.tsv`
once probing climbs back to the ceiling. On restart it restores a cap learned
within the past seven days on the same RAM size, basis and ceiling.
After a quiet minute with a request blocked only by the cap, a lowered cap rises by
5% of RAM up to the ceiling, even if compressor occupancy is still above the
freeze threshold (60%). Freeze-tier compressor pressure requires both tight
memory and occupancy at or above that threshold. When memory is tight, including
under freeze-tier pressure, the cap returns to the last 15 s average of counted
memory in use, bounded by the ceiling. A session, used for display, is the
nearest agent ancestor of the client or its parent process.

The daemon learns a command profile for unlabeled jobs and a separate profile
for each label and command signature pair. Labels of the form `repo: task`
also teach a shared profile for that repository and command when the `: `
separator is present in the retained 80-character label and the prefix has no
`?` characters, which can represent characters replaced during sanitization.
A labeled job looks up its own profile first, then its repository's profile if
its label names one. The legacy lookup falls back to the bare command profile if neither is
available, including for profiles from before labels were part of the key. A
repository or bare command profile is borrowed: it can lower a labeled job's
memory reservation below the cold default but never raise it above. Its runtime
is used as it is. The signature is the program name and up to two
plain arguments, with directories stripped. For repository-labelled Oxlint
and Oxfmt commands targeting individual files with extensions, the profile
can group runs across filenames and report formats. This works directly and
through `bunx`. A different configuration or mode such as `--type-aware` or
`--check` gets a different key. Whole-project runs, globs, nested config paths
and unrecognised options retain the ordinary command signature.

Each profile retains the largest memory peak from its
five most recent successful observations, and the longest runtime from its five
most recent successful runs, so a slow outlier ages out after five newer runs.
Only successful runs record a runtime, so a failure never shortens the estimate.
A run can only raise an existing memory estimate if it timed out, failed, was
interrupted, or lacks an explicit clean completion. It leaves the sample window
intact, and its higher peak ages out after five subsequent successful memory
samples. The client reports its child's maximum RSS and elapsed time in `DONE`,
using `wait4`. A run of at least three seconds that was sampled learns its
footprint peak alone, because RSS also counts reclaimable and clean pages; a
shorter or unsampled run learns the larger of its footprint peak and that RSS.
Up to 1000 profiles live in `sizes.tsv`; files written when profiles also held
CPU peaks still load, and those columns are ignored. A row written before the
recent runtimes were kept loads its one runtime as a single sample.

Each footprint sample sums the admitted command's own process group and live
descendants in other groups. A group that is the root of another running
admission is measured there. The daemon follows parent PIDs back to the live
command leader and checks its PID and start time. A group with any live member
that descends from that leader is eligible for a kill only at the cliff, even
after a job-control pipeline's first process exits. A stopped member resets the
admission's footprint plateau. Orphans reparented to launchd after the command
leader exits fall outside the admission.

`membrake status` shows the logical admission cap and the physical RAM
separately. The budget line adds the rolling background estimate to the
running jobs' current reservations and reports how much remains or how far
over budget they are. A growing job can take the total over the cap.

Each running row shows the latest footprint (`-` if unavailable), peak,
and reservation. The footprint is already accounted for in the reservation.
`[stopped member]` means a process in the job was stopped at the last
observation, which prevents a flat footprint from shrinking the reservation.
The frozen list only includes jobs held by the brake itself.

Waiting rows show position, estimated need and reason. `[ci]` marks CI
work. `[cold estimate]` includes commands with no measured size and those
whose borrowed size reached the default. A job that fits now can still
wait to protect the first request's start. After more than ten minutes in
the queue, a request still waiting while nothing runs is marked stalled
and gets one warning per idle spell in the events log.

A wait of two seconds or more ends with a line saying where it went, by the
reasons the client was given, for example `membrake: admitted after 437s;
waited 139s first in line without room (short by up to 37.5 GiB), 289s
behind without room, 7s fitted but held for the first request`. The events
log's `admit` line carries the same breakdown as the daemon counted it, and
its `finished` line puts the learned peak beside the reservation it was
charged.

### When the queue is unavailable

A live daemon owns a lock on its socket's adjacent `.pid` file and publishes
awake uptime to an adjacent `.heartbeat` file on each successful sample. A
heartbeat under 15 s old confirms that the sampler is active. While the
heartbeat advances, clients can stay queued or retry a full backlog
indefinitely, keeping the timestamp of their first attempt. They back off
between retries. A client whose connection drops after it is told its place
tries to rejoin for up to 30 s, backing off from 250 ms to at most 4 s. The
new daemon queues the request with its original class and timestamp. If the
client cannot rejoin, it exits with an error. A new client exits immediately
if there is no daemon, and a stale heartbeat (older than 60 s) also produces
an error.
A daemon restart leaves already running commands running. Each running client
keeps its connection open; when it drops, the client connects again, backing
off from 250 ms to at most 4 s, and tells the new daemon that its command still
runs as its process group. The daemon takes it back as admitted only if that
group's leader is the client's child, of the same user, and started before the
daemon began serving, so nothing can start this way without a turn. The command
counts again in the queue's accounting, keeps the brake's protection of
admitted jobs, holds new work behind it, and is learned from when it ends.

A nested `membrake exec` runs directly while the admitting client identified
by `MEMBRAKE_ADMITTED` is still running. The call queues when that client exits
or the inherited identity is invalid.
`membrake run --dry-run` grants turns immediately and logs what the queue
would have decided.

### Trust model

The daemon listens on `/var/run/membrake.sock` (`--socket PATH`), mode 0666, so
that any local user can ask for a turn. That is a **single-user Mac** trust
model: any local user can take a place in the line, and so can hold it. What the
daemon trusts is only what the kernel says about the other end (its pid and uid).
Client strings are printable and bounded. The daemon checks the reported
group's leader against the socket peer's identity before measuring it.
Completion usage comes from the client, so only trusted local users should
share this queue.

The scheduler is ported from the design of
[Buck2](https://github.com/facebook/buck2)'s local resource control (Apache
License 2.0, see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)).

## Using membrake with coding agents

membrake works on its own: the brake freezes whatever grows too big, with no
change to how anything is started. The queue works when heavy commands go
through `membrake exec`, so the agents have to be told, and ideally held to it.

**What to route through the queue:** commands that take gigabytes or minutes:
type-checks (`tsc`, `tsgo`), linters that type-check (`tsgolint`), test runners
(`vitest`, `jest`, `cargo test`, `bun test`), builds (`cargo build`,
`xcodebuild`, `swift build`) and gate or verify scripts. Not `git`, `ls`, `rg`
or a quick script: they would only wait for nothing.

### Claude Code

Put the rule where Claude Code reads it, in `CLAUDE.md` (the repository's, or
`~/.claude/CLAUDE.md` for every project):

```markdown
## Heavy commands

Run type-checks, test suites, builds and gate scripts through the memory queue:
`membrake exec --label "<repo>: <what>" -- <command>`. It starts the command at
once when the Mac has room and waits when it does not. Start long ones with the
Bash tool's `run_in_background`, so the tool's timeout cannot kill a command
that is still waiting for its turn. If a command seems stuck, run
`membrake status` first: it may be queued or frozen for memory and will
continue on its own. Do not kill and rerun it; that adds back the memory it is
waiting for.
```

To hold Claude Code to it rather than ask, add a `PreToolUse` hook that refuses
heavy commands that do not go through the queue. A minimal one
(`~/.claude/hooks/membrake-queue.sh`, executable; POSIX `sh` and `jq`):

```sh
#!/bin/sh
# Refuse heavy commands that skip the memory queue. Exit 2 blocks the command and
# shows the message to Claude.
heavy='(tsc|tsgo|tsgolint|vitest|jest|xcodebuild|cargo (build|test|clippy)|swift (build|test)|(bun|pnpm|npm|yarn) (test|run (test|check|typecheck|verify|build)(:[^ ]*)?))'
# A package runner's options: a flag, or a flag that takes the next word as its value.
valued='(-p|-F|-C|--package|--filter|--dir|--workspace|--prefix|--call)'
opts="( (-[^ ]*|$valued [^ ]+))*"
via="((npx|bunx|bun x|(pnpm|yarn|npm)$opts (exec|dlx))$opts )?"
cmd=$(jq -r '.tool_input.command // empty')
# Quoted text is not a command: replace each quoted string with _ (the first quote
# of either kind starts one; a backslash inside double quotes escapes the next
# character; a line end inside it does not end it). Then cut the command into
# segments at ; & | ( ) and line ends.
single="'[^']*'"
double='"([^"\\]|\\.)*"'
segments=$(printf '%s' "$cmd" | tr '\n' '\001' |
  sed -E "s/$single|$double/_/g" | tr ';&|()\001' '\n\n\n\n\n\n')
printf '%s\n' "$segments" | while IFS= read -r segment; do
  set -f; set -- $segment; set +f   # words; extra whitespace is gone
  while [ $# -gt 0 ]; do            # leading VAR=value assignments are not the program
    case $1 in [A-Za-z_]*=*) shift ;; *) break ;; esac
  done
  [ $# -gt 0 ] || continue
  line="$*"
  case $line in
    "membrake exec"|"membrake exec "*|"cpu-lock run"|"cpu-lock run "*) continue ;;
  esac
  if printf '%s\n' "$line" | grep -Eq "^$via([^ ]*/)?$heavy( |\$)"; then
    exit 1
  fi
done || {
  echo "Heavy command outside the memory queue: run it as membrake exec --label \"<what>\" -- <command> (in the background if it may wait)." >&2
  exit 2
}
exit 0
```

and register it in `~/.claude/settings.json`:

```json
{
  "hooks": {
    "PreToolUse": [
      {
        "matcher": "Bash",
        "hooks": [{ "type": "command", "command": "~/.claude/hooks/membrake-queue.sh" }]
      }
    ]
  }
}
```

The hook judges each segment of the command on its own. It refuses a segment whose
program, after any leading `VAR=value` assignments, is one of the listed tools,
alone or through `npx`, `bunx`, `pnpm exec`, `yarn dlx` or `npm exec`, with
a path in front of it if there is one, and with the runner's options, including those
that take the next word as their value (`npx --package typescript tsc`,
`pnpm --filter web exec vitest`); a segment that starts with `membrake exec` or
`cpu-lock run` is passed, and so is whatever follows it in that segment. So
`CI=1 pnpm test` and `cd app && tsc -p .` are refused, `membrake exec -- tsc -p .` and
`echo 'tsc -p .'` are not, and `membrake exec -- tsc && vitest run` is, for its second
half.

This is a heuristic for ordinary invocations, not a parser, and it stops habits and
mistakes, not a determined workaround. It does not look inside quotes, so
`bash -c 'tsc -p .'` gets through, and a quote that does not pair up can hide the
command after it (a backslash inside double quotes escapes the next character, so
`echo "a \"quoted; tsc -p .\""` is one string). It does not know wrappers other
than the ones above (`env`, `time`, `nice`), tools reached through a script
(`./check.sh`), or tools it was not given (`cargo check`, `bun run lint`). Extend the list to your own tools.

### Codex

Codex reads `AGENTS.md`. Add the same rule there, with Codex's own way of
running a long command in the background:

```markdown
## Heavy commands

Run type-checks, test suites, builds and gate scripts as
`membrake exec --label "<repo>: <what>" -- <command>`. It waits for memory when
the Mac is full. If a command seems stuck, check `membrake status` before
killing or rerunning it.
```

### Other agents and scripts

Any tool that runs shell commands can use the same line. A script admitted as
a whole can run its nested steps directly while its admitting client runs:

```sh
membrake exec --label "full check" -- ./scripts/verify.sh
```

### CI runners on the same Mac

Self-hosted runners have a fixed number of slots. Use `--protect-user NAME`
to exempt their account from freezes and kills. Admitted commands run at the
caller's CPU priority.

### People in a terminal

`membrake exec` works the same at a prompt. It prints nothing unless it has to
wait more than 2 s; then it says where it is in line:

```text
membrake: queued for memory (position 2, needs 3.1 GiB)
```

`Ctrl-C` while waiting gives up the place; nothing ran. A command that reads
from the terminal does not belong in the queue, because it runs in a process
group of its own.

### When a command seems stuck

```sh
membrake status
```

shows the queue (who waits, for how much memory, and what runs) and every
frozen job. A queued or frozen command continues on its own when memory
recovers. Killing and rerunning it puts its memory back on a machine that is
already short. The daemon's decisions are in `/var/log/membrake/events.log`.

## Limitations

- **macOS only.** It is built and tested on Apple Silicon; the Intel build
  evaluates but has not been run. The thresholds are first estimates.
  Watch `events.log` and `samples.tsv` and tell us what you see.
- **A job in your own terminal** that membrake freezes is reported as
  `suspended` by your shell. When membrake resumes it, it carries on in the
  background; type `fg` to bring it back to the foreground. Some coding agents
  also allocate pseudo-terminals.
- **Lifting the guard out of jetsam band 0** needs root (the LaunchDaemon). Run
  as a normal user, membrake can only request it.
- It acts on what it can see: as a normal user, only that user's jobs.

## Credits

membrake stands on [oomguard](https://github.com/trentshaines/oomguard)'s
research into what actually crashes a Mac out of memory, and on
[earlyoom-rs-mac](https://github.com/haydenflinner/earlyoom-rs-mac)'s macOS
system-call groundwork. Both are MIT licensed. The queue is ported from the
design of [Buck2](https://github.com/facebook/buck2)'s scheduler, which is
Apache 2.0 licensed. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## Contributing

Issues and pull requests are welcome. The policy is a pure function, so most
changes can be proven with a recorded or synthetic sample sequence in
`src/engine.rs`. **Never test by filling memory on purpose:** record a real
episode with `membrake run --dry-run` and replay it.

## License

MIT
