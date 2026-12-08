# agent-watch

`aw` watches long-running background work and records useful state changes as
events. It uses Python's standard library and stores runtime data separately
from the source tree.

The daemon polls targets, keeps a sequence-numbered event log, and delivers
events to a Claude Code session or a configured push adapter. See
[the target reference](docs/targets.md), [configuration](docs/config.md),
[agent setup](docs/agents.md), and
[the event protocol](docs/protocol.md).

## Quick start

Python 3.10 or newer is required, also as `python3` on remote hosts probed
over SSH. Install from a checkout with:

```sh
pipx install .
```

Or copy `aw.py` to a directory on `PATH` as `aw`; keep it executable.

For Claude Code, add these hooks to its settings. `StopFailure` covers turns
that end in an API error, which skip `Stop`:

```json
{"hooks":{
  "Stop":[{"hooks":[{"type":"command","command":"aw hook","asyncRewake":true,"timeout":3600}]}],
  "StopFailure":[{"hooks":[{"type":"command","command":"aw hook","asyncRewake":true,"timeout":3600}]}]
}}
```

Add a target in the same command batch that starts the work:

```sh
aw add pid:1234 name=build log=/tmp/build.log stall=15m
```

In a Codex session, start the Codex app server, then run `aw add ...` in that
session; `aw` reads `CODEX_THREAD_ID` automatically. No adapter setup is needed.

`aw check` delivers and acknowledges pending pull-mode events; the hook or a
waiter will not deliver them again. Use `aw log` (event history) or `aw status`
(target status) for a read-only look. In push mode, `aw check` is read-only. More
examples and configuration are in [agent setup](docs/agents.md),
[target reference](docs/targets.md), and [event protocol](docs/protocol.md).

For other schedulers and services, use a [`cmd:` status probe](docs/targets.md#command-probes).
Sets are intended for a few to tens of targets. Keep state on local disk and
schedule `aw ensure` every five minutes for push delivery health warnings; see
[agent setup](docs/agents.md#daemon-health).
