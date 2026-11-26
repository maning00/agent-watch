# Design and state

The daemon probes targets and writes state plus an append-only JSON-lines event
log under `AW_DATA/sets/<name>/`. Consumers use an `acked` cursor containing the
last delivered sequence and byte offset. The daemon repairs the next sequence
from the event log at startup, so an event appended just before a crash cannot
cause a sequence to be reused.

`DATA/host` binds a state directory to its first host. Daemon and delivery locks
are kept under `/tmp/aw-<uid>/`, keyed by the real path of the state directory;
this avoids relying on shared-filesystem locking. To move the directory, stop
the old daemon and run `aw rehost` on the new host.

Every set has one `delivery` record: Claude pull, Codex push, command push, or
unowned pull. The per-set delivery lock covers rechecking this record, planning
the batch, handing it to an adapter and advancing the cursor. The daemon's
probe loop does not wait for adapters; each set gets at most one delivery
worker. Retry state is separate from target state and survives restarts.

Push delivery advances the cursor only after an adapter reports success. A
crash between acceptance and cursor update can cause a duplicate, and a timeout
may be uncertain. Claude hooks advance before requesting the host wake, so that
path can lose a wake. Neither mode guarantees that an agent completed the work.

The state directory is local to one host. Linux is the supported platform;
macOS support is best effort. Windows and shared cross-host state are out of
scope.


## Probe phase

Each poll creates one task per remote host (one SSH request for Slurm and files),
two local tasks (Slurm; log and exit-code files), and one per Docker or command
target. Docker/command tasks are keyed by set and target. PID checks stay inline.
All tasks share a 120-second deadline. A task still running from an earlier poll
is not restarted; each poll has its own result container and ignores late results.
There is no concurrency limit: the expected size is a few to tens of targets per
set, with thread count bounded by live tasks.

Local and remote Slurm use the same script, a 75-second query budget and ordering
by last attempt, including failed attempts. Each subprocess timeout is capped by
the remaining budget. Partial results advance completed jobs; unreached jobs
freeze. Remote probes finish within 85 seconds, before the 110-second SSH timeout,
returning one JSON response. Only a successful empty accounting query means a
job is gone; query failure freezes its state.

Evaluation treats state and logs separately. Successful log sources advance even
when another component fails. Any failed configured log source suppresses STALL.
A file read error freezes file state; a missing file is a valid observation.
Exited PID targets with `done=` defer END/FAIL until configured logs are readable.
Log scanning returns per-type counts and first error / last note / last done
examples, classifying each line in done, note, error order. A shared scanner
handles CR, LF and CRLF and skips records over 64 KiB through their next
line ending, bounding memory without inventing fragment matches. Docker output is
scanned as it arrives, and its cursor advances to the successful request's
`--until`, avoiding gaps between probing and evaluation.

Failures reuse UNREACH/REACH independently for host aliases, `slurm`, `local`,
`docker:<name>` and `cmd:<label>`. A frozen-target count describes only targets
whose state could not advance because of that task.

## Daemon progress and health

`daemon.poll` stores `<pid> <time>` only after a completed poll. `daemon.start`
stores the first start attempt after that poll, written before spawning and at
daemon lock acquisition only when no later attempt is recorded. Crash loops do
not refresh it. `daemon.pid` stores `<pid> <host> <poll interval>`.

The reference is the later of poll completion and first start attempt. An episode
becomes unhealthy after `max(AW_STUCK, recorded poll interval + 240)` seconds.
The episode ID is that reference time. A held daemon lock means STUCK; an unlocked
daemon means DOWN. New replacements get a grace period, while repeated crashes
before the first poll eventually become DOWN. Self-healed outages are not reported.

Pull health markers live in `DATA/health/<lease>`, separate from lease names.
Delivery takes set locks, rechecks ownership and the waiter token, and claims the
episode with compare-and-set under the lease lock. At least one owned active pull
set must remain. A mismatched data host uses only a local, per-session diagnostic
marker under `/tmp/aw-<uid>/`.

Push health is initiated by `aw ensure` and uses the existing `deliver_push`
lock, adapter and retry state. It rechecks health, episode, current destination,
host, pause and backoff. Success writes `sets/<set>/health` with episode plus
destination fingerprint, leaving `acked` unchanged. Normal event success cannot
clear that marker. A destination change permits one warning at the new destination.

PID liveness and identity are sampled before log and exit-code probe tasks start;
a process alive in that snapshot gets any terminal decision on a later poll.

Task keys distinguish local Slurm, local logs, remote hosts and individual
targets. File and exit-code read failures affect only their owning targets and
the health label in that target's set; other successful components still advance.
