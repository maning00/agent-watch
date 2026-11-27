# Configuration

aw requires Python 3.10 or newer and uses only the standard library. Remote
hosts probed over SSH need `python3` 3.10 or newer as well. Linux is
supported; macOS is best effort. Sets normally contain a few to tens of targets.

The config file is `$AW_CONFIG`, defaulting to `~/.config/aw/config.ini`.
Environment variables override file values. There is no interpolation: `%` in
a regular expression is literal.

```ini
[hosts]
cluster = me@login.cluster.example.org

[ssh]
args = ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=10 -o ServerAliveCountMax=2

[codex]
bin = /path/to/codex

[errors]
extra = application failure|request failed with 5[0-9][0-9]
```

| File setting | Environment override | Default / purpose |
| --- | --- | --- |
| `[hosts] <alias>` | `AW_HOST_<alias>` | No remote hosts; SSH destination for an alias. |
| `[ssh] args` | `AW_SSH` | The full SSH command above, split into arguments. |
| `[codex] bin` | `AW_CODEX_BIN` | `codex` on PATH. |
| `[errors] extra` | `AW_ERR_EXTRA` | Empty; append a regex to default error rules. |

Configuration and environment are read at process startup. To apply changes to
the daemon, run `aw stop-daemon`, wait for it to exit, then `aw ensure`.
`aw status` and `aw log` do not start the daemon.

These environment variables have no config-file counterpart. Timing values are
seconds (numbers); target options also accept `s`, `m`, `h`, and `d` suffixes.

| Variable | Default / purpose |
| --- | --- |
| `AW_DATA` | `$XDG_STATE_HOME/aw`, or `~/.local/state/aw`; persistent state. |
| `XDG_STATE_HOME` | `~/.local/state`; base for the default data path. |
| `AW_CONFIG` | `~/.config/aw/config.ini`. |
| `AW_POLL` | `60`; poll interval. |
| `AW_STUCK` | `600`; minimum unhealthy-daemon threshold. The daemon's recorded poll interval plus 240 seconds is also allowed. |
| `AW_HB` | `3300`; pull waiter heartbeat interval. |
| `AW_UNREACH` | `600`; continuous probe failure before UNREACH. |
| `AW_ERRCOOL` | `600`; repeated ERROR coalescing interval. |
| `AW_STALL` | `900`; default stall interval when logs are configured. |
| `AW_TAIL_GRACE` | `180`; continue scanning logs after terminal state. |
| `AW_SETTLE_SCALE` | `1`; multiply delivery coalescing windows (75/150/300 seconds). |
| `AW_SCONTROL`, `AW_SACCT` | `scontrol`, `sacct`; local Slurm executables. Remote probes use the remote PATH. |
| `AW_SET` | Default set name; `--set NAME` takes precedence. |
| `AW_SESSION` | Explicit `agent:id`; takes precedence over automatic session detection. |
| `CLAUDE_CODE_SESSION_ID` | Automatic Claude pull ownership, after `AW_SESSION`. |
| `CODEX_THREAD_ID` | Automatic Codex push destination, after Claude detection. |

Hook input can explicitly identify its Claude session. Without a session,
`aw add --set NAME ...` creates an unowned pull set. Use `aw deliver` to change
an existing destination; environment changes do not transfer ownership.

The configured `AW_DATA` root is resolved once with `realpath`; a symlinked root
is supported. Directory checks below that root still reject unsafe directories.

Use a local disk for `AW_DATA`. One data directory belongs to one host. With a
shared home directory, choose a separate local path on each host or use aw on
one host and probe remote targets through SSH. A hung state filesystem can
block both the daemon and its consumers, preventing health reporting.

aw sets `umask 077`. Existing data directories are not silently repaired.
`aw doctor` checks the targets directory chain and error regexes. Before making
an unsafe directory private with `chmod -R go-w`, inspect its targets and any
scripts they execute. See [targets](targets.md) for command execution rules.
