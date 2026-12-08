# Agent integrations

Each set has one delivery mode. Inspect or change it with `aw status` and
`aw deliver --set NAME ...`.

## Claude Code

Use the `Stop` and `StopFailure` hooks with `asyncRewake: true` and `aw hook` as
the command. Claude Code runs `StopFailure` instead of `Stop` when a turn ends
in an API error. Without it, a turn that an `aw` wake started and an API error
ended leaves no waiter until the next user message. The hook waits for a due
event or a heartbeat, writes the batch to standard error, advances the cursor,
and exits 2 to request a wake. Claude Code's hook contract means this path is
at-most-once: if the host does not deliver the wake, the cursor has already
advanced. The events remain available through `aw log`.

Add this to Claude Code settings, then start a new session:

```json
{
  "hooks": {
    "Stop": [{
      "hooks": [{
        "type": "command",
        "command": "aw hook",
        "asyncRewake": true,
        "timeout": 3600
      }]
    }],
    "StopFailure": [{
      "hooks": [{
        "type": "command",
        "command": "aw hook",
        "asyncRewake": true,
        "timeout": 3600
      }]
    }]
  }
}
```

After a `/clear` or a new session, run `aw adopt --set NAME` to assign that set
to the current Claude session again.

Running `aw hook` or `aw wait` by hand from a shell inside a Claude session
inherits `CLAUDE_CODE_SESSION_ID` and, by default, replaces that session's current
waiter. The replaced waiter exits; `aw wait` prints the "superseded" notice.
Re-arm the normal waiter after a manual test. To isolate tests, use a separate
test set and clear inherited identity variables, or set a test identity:

```sh
env -u CLAUDE_CODE_SESSION_ID -u AW_SESSION -u CODEX_THREAD_ID aw wait --set test-set
env AW_SESSION=claude:aw-test aw hook </dev/null
```

The first command needs an unowned test set; the second needs a set owned by
`claude:aw-test`. `AW_SESSION` overrides the inherited Claude session variable.
A `session_id` supplied in hook JSON takes precedence over environment variables,
so use empty stdin for manual hook tests as shown above.

Each wake is one request that reads the session context again. With a one-hour
prompt-cache TTL, a heartbeat just under 60 minutes can reuse the cached context;
with a five-minute TTL, each wake after that window writes the context again.
`AW_HB` controls the heartbeat interval.

## Codex

In a Codex session, `CODEX_THREAD_ID` is used when creating a set. For example:

```sh
aw add pid:1234 name=analysis log=/tmp/analysis.log
```

The daemon sends due batches with `codex queue --remote unix:// --resume`.
The Codex app-server daemon must run on the same host as the aw data directory.
`Queued message <id>` confirms that the message entered the queue; it does not
confirm that the agent processed it. Push delivery is at-least-once and may
repeat after a crash or an uncertain timeout. The summary includes a sequence
range so integrations can deduplicate.

Use a Codex binary compatible with the app server. Set `AW_CODEX_BIN` or
`[codex] bin` in the config file to select it. `aw doctor` checks that the
binary can report its version and that the app-server control socket exists.

## Command adapter

Use an executable that reads the summary from standard input and exits with:

- `0` when the batch was accepted;
- `75` when it should be retried;
- any other nonzero code when it cannot be retried.

For example:

```sh
aw deliver --set batch command --timeout 45 -- ./notify.sh
```

The adapter runs in the set directory. Before execution, aw checks the private
data/set directory chain and checks ownership, permissions and regular-file type
on the same opened `delivery` descriptor. A symlink or unsafe command delivery
configuration pauses delivery with a fatal error; inspect and fix it before
resuming. `AW_SET`, `AW_SEQ_FIRST`, `AW_SEQ_LAST`
and `AW_EVENTS_FILE` identify the batch. The JSON event file is mode `0600` in
`outbox/`; it is removed after success and replaced on a later attempt after a
failure. A timeout is retried. Commands can run more than once, so use the
sequence range for idempotency. Do not use `--resume` to attach a separate
command-driven session while its interactive interface is open.

## Other clients

Cursor CLI has no supported adapter in this release. Use `aw check` or
`aw wait --set NAME` to consume pull-mode events, or use the command adapter for
a pipeline.

## Daemon health

For push delivery (Codex or command), schedule `aw ensure` on the data host every
five minutes, for example with cron:

```cron
*/5 * * * * /absolute/path/aw ensure >>/local/path/aw-ensure.log 2>&1
```

Set the same `AW_DATA` and `AW_CONFIG` in that job's environment as for the
daemon. `ensure` starts a missing daemon, then reports persistent DOWN or STUCK
through each set's push destination. Retry/backoff and fatal pauses apply to
health warnings too. `aw ensure` exits nonzero if a launch attempt fails or the
daemon is unhealthy, so timer jobs can detect a failure. An observed launch
failure is an immediate DOWN warning, deduplicated by episode. Successful health
delivery does not acknowledge events.
For command adapters, a health batch has an empty JSON event list and empty
`AW_SEQ_FIRST` / `AW_SEQ_LAST`; handle it separately from sequence deduplication.

Pull waiters check every 30 seconds and send at most one health warning per
outage episode, including current pending events. Streams print one warning per
episode. A quickly self-healed outage sends no warning. STUCK requires
`kill -KILL <pid>`, then `aw ensure`; for DOWN, inspect `daemon.log`.

Keep `AW_DATA` on a local disk: if the state filesystem hangs, neither the daemon
nor a consumer can reliably report health. A data directory belongs to one
host. On another host, aw gives a local diagnostic without changing shared
leases, health markers or cursors. Choose separate local data directories when
using several hosts. Remote targets still work through SSH.

See [configuration](config.md) for all settings and restart instructions.
