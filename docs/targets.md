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
| `cmd:<label>` | A shell command reporting an external job status. |

For Slurm or file targets, `host=<alias>` selects a configured remote host. The
alias form `<alias>:<job>` is shorthand for a remote Slurm target.

Options:

- `name=LABEL` sets a display name.
- `log=PATH[,GLOB...]` scans local or remote logs. `log=docker` scans container logs.
- `stall=15m` reports a running target without log growth; `stall=0` disables it.
- `max=3h` reports a running target past its expected duration.
- `done=REGEX` marks completion, `note=REGEX` emits a note, and `err=REGEX`
  replaces the default error matcher. `err+=REGEX` extends it.
- `preset=gpu,serving` adds both accelerator and service-runtime errors. Either
  preset can also be used alone; unknown names are configuration errors.
- `from=end` ignores existing log contents on first scan; the default is `from=start`.

Example:

```sh
aw add slurm:12345 name=training log='logs/train*.log' stall=20m max=8h preset=gpu
aw add file:/tmp/build/progress.log done='BUILD COMPLETE' err+='compiler error'
```

Targets are parsed on each poll. A `#` starts a comment only outside quotes at
the start of a word: `file:/tmp/run#1.log` and quoted `run='echo " # text"'`
are preserved. Malformed lines produce CONFIG; valid lines still work.

Error matching starts with `err=` when present, otherwise built-in defaults
plus global extra. It then adds all selected presets and `err+=`. An explicit
`err=` replaces both defaults and global extra. The built-in rules cover tracebacks, segmentation faults, core
dumps, out-of-memory messages, killed processes, and ERROR/FATAL/FAILED words.
`[errors] extra` or `AW_ERR_EXTRA` extends defaults. An unusable extra falls back
to built-in rules and emits one CONFIG per set. Rules are regular expressions;
use scoped flags such as `(?i:failure)`. Lines are classified once, in
`done` > `note` > `err` order. CR, LF and CRLF end records. A record over 64 KiB
is skipped through its next line ending, without matching its prefix; scanning
then continues. See [configuration](config.md).

## Command probes

```sh
aw add cmd:build run='/absolute/path/status-build 123' timeout=30s log=/tmp/build.log
```

`run=` is required and executes through `/bin/sh -c`, with empty standard input,
the set directory as its working directory, and inherited environment plus
`AW_SET` (set name) and `AW_TARGET` (label). Use absolute paths for scripts.
`timeout=` defaults to 30 seconds and must be greater than zero and at most 100
seconds. Both options are exclusive to `cmd:`; `host=` is unsupported. Put SSH
inside your command if needed. All general log and timer options also apply.

Exit zero and print one of these words as the first word on the first nonempty
stdout line (case insensitive). The remainder of that line, up to 200 characters,
is displayed as status detail.

| Word | Meaning / event |
| --- | --- |
| `pending` | Waiting; ADDED on first observation. |
| `running` | Running; START, or ADDED on first observation. |
| `suspended` | Paused; SUSPEND on transition. |
| `done` | Successful terminal state; END. |
| `failed` | Failed terminal state; FAIL. |
| `gone` | No longer present, final result unknown; LOST. |

Running to pending emits REQUEUE. A first observation in a terminal state emits
END/FAIL/LOST with “already finished”. After the first terminal result, `run=`
is never executed again; configured logs are still scanned during the tail grace.

Nonzero exit, timeout or unknown output is a probe failure, not a job failure.
State freezes; persistent failure emits UNREACH and recovery emits REACH, using
`cmd:<label>` as the label. `aw status` includes the last probe error. Output is
drained continuously, retaining only the first 64 KiB stdout and last 1 KiB
stderr. A timeout kills the command's process group, including descendants.

A command probe executes code with your permissions. The data directory,
`sets/`, set directory and targets file must all belong to you and must not be
group/other writable. The targets file must be a regular file, opened and checked
through the same descriptor. A symlink targets file cannot authorize commands.
Unsafe `cmd:` lines produce CONFIG while other target kinds remain usable;
`aw add` and `aw rm` refuse to edit unsafe targets. Inspect the contents before
fixing permissions. New files/directories are private through `umask 077`.

See [GitHub Actions](../examples/cmd/github-actions.py) and
[Kubernetes Job](../examples/cmd/kubernetes-job.py) for short status translators.
These need their respective CLI tools, credentials and access to your service.

Probes run concurrently, with one live instance per task and a shared 120-second
deadline. Use a few to tens of targets per set. Failed log reads suppress STALL;
missing files can appear later. Slurm shares a query budget across jobs, rotating
by last attempt; unreached jobs wait for the next poll without changing state.
