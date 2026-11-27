# Event protocol

Start the watcher in the same command batch that starts background work:

```sh
submit-work
aw add slurm:12345 name=training log=/tmp/training.log
```

Each event has a monotonically increasing `seq`, a type, a target name and a
short explanation. A delivered summary covers a sequence range. Treat that
range as an idempotency key: if the same range appears again, ignore work you
have already completed for it.

| Event | Suggested response |
| --- | --- |
| `FAIL`, `LOST` | Inspect the exit status and recent logs; decide whether to retry. |
| `ERROR` | Inspect the matching log line and determine whether the run can continue. |
| `STALL`, `OVERDUE` | Check whether the process is active or stuck; adjust thresholds if expected. |
| `REQUEUE`, `SUSPEND` | Check why the scheduler paused or restarted the work. |
| `UNREACH` | Check the remote host; its targets are temporarily not updated. |
| `START` | Confirm startup and expected completion time. |
| `END`, `DONE` | Collect results and remove the finished target. |
| `CONFIG` | Fix the target line or watcher configuration. |
| `ADDED`, `RESUMED`, `REACH`, `STATE`, `NOTE` | Use as context for the related work. |

Information-only events do not trigger delivery by themselves. A due event
includes all currently pending events in that set. The normal coalescing windows
are 75 seconds for urgent events, 150 seconds for normal events and 300 seconds
for starts.

`aw check` delivers and acknowledges pending pull-mode events immediately, even
before their coalescing windows expire. They will not be delivered again by the
hook or a waiter. Use `aw log` for read-only event history or `aw status` for
read-only target status. In push mode, `aw check` does not acknowledge events.

When no action is needed, acknowledge the notice briefly without running more
tools. Push adapters report acceptance by the delivery interface, not task
completion. Their retry policy can repeat an uncertain delivery.
