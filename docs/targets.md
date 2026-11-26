# Targets

Add one target per line with `aw add` or edit the file printed by `aw path`.
Options are shell-quoted `key=value` words.

| Target | What is observed |
| --- | --- |
| `slurm:<job>` | A local Slurm job through `scontrol`, with `sacct` as a fallback. |
| `<alias>:<job>` | A Slurm job through a host alias from `[hosts]` or `AW_HOST_<alias>`. |
| `docker:<name>` | Container state, restarts, exit code and optional Docker logs. |
| `pid:<pid>` | Process liveness; `rc=<path>` can provide its exit code. |
| `file:<path>` | File creation, growth, errors, stalls and completion markers. |

For Slurm or file targets, `host=<alias>` selects a configured remote host. The
alias form `<alias>:<job>` is shorthand for a remote Slurm target.

Options:

- `name=LABEL` sets a display name.
- `log=PATH[,GLOB...]` scans local or remote logs. `log=docker` scans container logs.
- `stall=15m` reports a running target without log growth; `stall=0` disables it.
- `max=3h` reports a running target past its expected duration.
- `done=REGEX` marks completion, `note=REGEX` emits a note, and `err=REGEX`
  replaces the default error matcher. `err+=REGEX` extends it.
- `preset=gpu` adds common accelerator errors; `preset=serving` adds common
  service-runtime errors.
- `from=end` ignores existing log contents on first scan; the default is `from=start`.

Example:

```sh
aw add slurm:12345 name=training log='logs/train*.log' stall=20m max=8h preset=gpu
aw add file:/tmp/build/progress.log done='BUILD COMPLETE' err+='compiler error'
```

`cmd:` probes are not part of this release. Targets are parsed from a plain text
file on each daemon poll; malformed lines produce a `CONFIG` event.
