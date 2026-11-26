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
