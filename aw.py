#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""aw (agent watch): a persistent, low-noise watcher for background work.

One daemon per host polls every target listed in $AW_DATA/sets/<set>/targets and appends
meaningful transitions to $AW_DATA/sets/<set>/events.log (JSON lines, seq-numbered).
Consumers deliver the events not yet acknowledged to the owning session:
  aw hook    Stop/StopFailure hook entry (asyncRewake): blocks until events or heartbeat
  aw wait    the same for a background Bash command (exit 0 = deliver; re-arm needed)
  aw stream  Monitor mode: print events as they come, exit before the 30-min Monitor cap
  aw check   deliver and acknowledge pending pull events + status, never blocks
             acknowledged events will not be delivered again by a hook or waiter
  aw log / aw status  read-only event history / target status
Target editing: aw add / aw rm, or edit the targets file directly (picked up next poll).
See docs/protocol.md for the event protocol.
"""
import configparser, fcntl, glob, hashlib, json, os, re, shlex, signal, shutil, socket, stat, subprocess, sys, threading, time
import traceback, errno, selectors, warnings
from contextlib import ExitStack

STATE_HOME = os.path.expanduser(os.environ.get('XDG_STATE_HOME', '~/.local/state'))
DATA = os.path.realpath(os.path.expanduser(os.environ.get('AW_DATA', os.path.join(STATE_HOME, 'aw'))))
SETS = os.path.join(DATA, 'sets')
LEASES = os.path.join(DATA, 'leases')


def envf(name, default):
    return float(os.environ.get(name, default))


POLL = envf('AW_POLL', 60)
HB = envf('AW_HB', 3300)
UNREACH = envf('AW_UNREACH', 600)
ERRCOOL = envf('AW_ERRCOOL', 600)
STALL_DEFAULT = envf('AW_STALL', 900)
GRACE = envf('AW_TAIL_GRACE', 180)
_SC = envf('AW_SETTLE_SCALE', 1)
SETTLE = {'urgent': 75 * _SC, 'normal': 150 * _SC, 'start': 300 * _SC}
CONFIG = configparser.ConfigParser(interpolation=None)
CONFIG.read(os.path.expanduser(os.environ.get('AW_CONFIG', '~/.config/aw/config.ini')))
SSH = shlex.split(os.environ.get('AW_SSH', CONFIG.get('ssh', 'args', fallback=
                  'ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=10 -o ServerAliveCountMax=2')))
HOSTS = dict(CONFIG.items('hosts')) if CONFIG.has_section('hosts') else {}
HOSTS.update({k[8:]: v for k, v in os.environ.items() if k.startswith('AW_HOST_')})
CODEX_BIN = os.environ.get('AW_CODEX_BIN', CONFIG.get('codex', 'bin', fallback='codex'))
DEFAULT_ERR = (r'Traceback \(most recent call last\)|Segmentation fault|core dumped|'
               r'[Oo]ut of memory|OutOfMemoryError|\bKilled\b|Fatal Python error|'
               r'\bERROR\b|\bFATAL\b|\bFAILED\b')
CLASS = {'FAIL': 'urgent', 'LOST': 'urgent', 'REQUEUE': 'urgent', 'ERROR': 'urgent',
         'STALL': 'urgent', 'OVERDUE': 'urgent', 'UNREACH': 'urgent', 'SUSPEND': 'urgent',
         'CONFIG': 'urgent', 'START': 'start', 'END': 'normal', 'DONE': 'normal',
         'NOTE': 'normal', 'ADDED': 'info', 'REACH': 'info', 'RESUMED': 'info', 'STATE': 'info'}
ERR_EXTRA = os.environ.get('AW_ERR_EXTRA', CONFIG.get('errors', 'extra', fallback=''))
PROBE_TIMEOUT = 120
OPTS = {'name', 'log', 'stall', 'max', 'err', 'err+', 'done', 'note', 'from', 'rc', 'host', 'preset', 'run', 'timeout'}
LOCAL_KINDS = {'slurm', 'docker', 'pid', 'file', 'cmd'}
PRESETS = {
    'gpu': r'NCCL|HSA|CUDA error|ECC|Memory access fault',
    'serving': r'EngineDeadError|Scheduler hit an exception',
}


PROBE_SRC = r'''
import glob as _g, json as _j, os as _o, re as _r, stat as _st, subprocess as _s, time as _t

def _run(cmd, deadline):
    remaining = deadline - _t.monotonic()
    if remaining <= 0:
        return 124, '', 'budget exhausted'
    try:
        p = _s.run(cmd, stdout=_s.PIPE, stderr=_s.PIPE, universal_newlines=True,
                   timeout=min(40, remaining))
        return p.returncode, p.stdout, p.stderr
    except _s.TimeoutExpired:
        return 124, '', 'timeout'

def _slurm(job, scontrol, sacct, deadline):
    try:
        rc, out, err = _run([scontrol, 'show', 'job', '-o', str(job)], deadline)
        line = next((l for l in out.splitlines() if l.startswith('JobId=')), '')
        if rc == 0 and line:
            d = dict(_r.findall(r'(\w+)=(\S*)', line))
            if not d.get('JobState'):
                return {'src': 'error', 'err': 'scontrol returned no JobState'}
            d['src'] = 'scontrol'; return d
        if 'Invalid job id' not in err:
            return {'src': 'error', 'err': (err or out or 'scontrol failed').strip()[:120]}
        rc, out, err = _run([sacct, '-n', '-X', '-P', '-j', str(job), '-o', 'State,ExitCode,End,NodeList'], deadline)
        if rc:
            return {'src': 'error', 'err': (err or 'sacct failed').strip()[:120]}
        rows = [l.split('|') for l in out.splitlines() if l.strip()]
        if rows:
            r = rows[-1]
            return {'src': 'sacct', 'JobState': r[0].split()[0], 'ExitCode': r[1], 'EndTime': r[2],
                    'NodeList': r[3] if len(r) > 3 else ''}
        return {'src': 'none'}
    except Exception as e:
        return {'src': 'error', 'err': str(e)[:120]}

def _rules(rules):
    rx = {k: _r.compile(v) for k, v in rules.items()}
    rx['_any'] = _r.compile('|'.join('(?:%s)' % v for v in rules.values()))
    return rx


def _matches():
    return {'counts': {'done': 0, 'note': 0, 'err': 0}, 'examples': {}}

def _classify(line, rx, res):
    if not rx['_any'].search(line):
        return
    for k in ('done', 'note', 'err'):
        if k in rx and rx[k].search(line):
            res['counts'][k] += 1
            if k != 'err' or k not in res['examples']:
                res['examples'][k] = line.strip()[:300]
            break

class _Scanner:
    def __init__(self, rx):
        self.rx, self.result = rx, _matches()
        self.pending = b''
        self.skipping = self.after_cr = False
        self.size = 0

    def _append(self, part):
        if self.skipping:
            return
        if len(self.pending) + len(part) > 65536:
            self.pending, self.skipping = b'', True
        else:
            self.pending += part

    def feed(self, chunk):
        self.size += len(chunk)
        if not chunk:
            return
        if self.after_cr and chunk.startswith(b'\n'):
            chunk = chunk[1:]
        self.after_cr = False
        start = 0
        for end in _r.finditer(b'\r\n?|\n', chunk):
            self._append(chunk[start:end.start()])
            if not self.skipping:
                _classify(self.pending.decode('utf-8', 'replace'), self.rx, self.result)
            self.pending, self.skipping = b'', False
            start = end.end()
            self.after_cr = end.group() == b'\r' and start == len(chunk)
        self._append(chunk[start:])

    def finish(self):
        if self.pending and not self.skipping:
            _classify(self.pending.decode('utf-8', 'replace'), self.rx, self.result)
        return self.result


def _scan(path, off, rx, cap):
    with open(path, 'rb') as f:
        st = _o.fstat(f.fileno())
        size = st.st_size
        if off > size:
            off = 0
        res = dict(_matches(), size=size, mtime=st.st_mtime, off=off, skipped=0)
        if size > off:
            start = max(off, size - cap); res['skipped'] = start - off
            previous = b''
            if start:
                f.seek(start - 1); previous = f.read(1)
            f.seek(start); data = f.read(size - start)
            end = max(data.rfind(b'\r'), data.rfind(b'\n')) + 1
            if not end:
                return res  # Wait for a complete record, including an oversized one.
            res['off'] = start + end
            scanner = _Scanner(rx)
            scanner.after_cr = previous == b'\r'
            scanner.skipping = start > off and previous not in (b'\r', b'\n')
            for pos in range(0, end, 65536):
                scanner.feed(data[pos:min(end, pos + 65536)])
            res.update(scanner.finish())
        return res


def _probe(spec, out):
    deadline = _t.monotonic() + spec.get('budget', 75)
    for j in sorted(spec.get('slurm', []), key=lambda j: spec.get('attempts', {}).get(str(j), 0)):
        if _t.monotonic() >= deadline:
            break
        out['attempted'][str(j)] = _t.time()
        out['slurm'][str(j)] = _slurm(j, spec.get('scontrol', 'scontrol'), spec.get('sacct', 'sacct'), deadline)
    for f in spec.get('files', []):
        rx = _rules(f['re'])
        r = out['files'][f['key']] = {g: {'error': 'log scan interrupted'} for g in f['globs']}
        for g in f['globs']:
            try:
                wild = next((i for i, part in enumerate(g.split('/')) if any(c in part for c in '*?[')), None)
                if wild is not None:
                    parent = '/'.join(g.split('/')[:wild]) or ('.' if not g.startswith('/') else '/')
                    _o.listdir(parent)  # glob silently hides traversal failures
                    paths = sorted(_g.glob(g))
                else:
                    paths = [g]
                for p in paths:
                    try:
                        st = _o.stat(p)
                        if not _st.S_ISREG(st.st_mode):
                            if wild is not None:
                                continue
                            raise OSError('not a regular file')
                        off = f['offs'].get(p)
                        if off is None:
                            off = 0 if f.get('from', 'start') == 'start' else st.st_size
                        r[p] = _scan(p, off, rx, f.get('cap', 8 << 20))
                    except FileNotFoundError:
                        r.pop(p, None)
                    except OSError as e:
                        r[p] = {'error': str(e)[:120]}
                if wild is not None:
                    r.pop(g, None)
            except FileNotFoundError:
                r.pop(g, None)
            except OSError as e:
                r[g] = {'error': str(e)[:120]}
        out['files'][f['key']] = r
    for key, path in spec.get('rc', {}).items():
        try:
            with open(path) as f:
                out['rc'][key] = {'value': f.read(1024).strip()}
        except FileNotFoundError:
            out['rc'][key] = {'value': ''}
        except (OSError, UnicodeError) as e:
            out['rc'][key] = {'error': str(e)[:120]}
    return out

class _Budget(BaseException):
    pass

def probe(spec):
    out = {'now': _t.time(), 'slurm': {}, 'files': {}, 'rc': {}, 'attempted': {}}
    if not spec.get('remote'):
        return _probe(spec, out)
    import signal
    def expired(*_):
        raise _Budget()
    signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, 85)
    try:
        _probe(spec, out)
    except _Budget:
        out['error'] = 'remote probe budget exhausted'
        for f in spec.get('files', []):
            out['files'].setdefault(f['key'], {g: {'error': out['error']} for g in f['globs']})
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
    return out
'''
_probe_ns = {}
exec(PROBE_SRC, _probe_ns)


def probe_local(spec):
    return _probe_ns['probe'](spec)


def probe_remote(dest, spec):
    script = PROBE_SRC + '\nprint(_j.dumps(probe(%r)))\n' % (dict(spec, remote=True),)
    try:
        p = subprocess.run(SSH + [dest, 'python3', '-'], input=script, capture_output=True,
                           text=True, timeout=110)
        if p.returncode != 0:
            return None, 'ssh rc=%d %s' % (p.returncode, p.stderr.strip()[-160:])
        return json.loads(p.stdout.strip().splitlines()[-1]), None
    except Exception as e:
        return None, '%s: %s' % (type(e).__name__, str(e)[:160])


def run_bounded(argv, timeout, cwd=None, env=None, scan=None, merge=False):
    """Drain both pipes, retaining only the public output limits."""
    p = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT if merge else subprocess.PIPE,
                         cwd=cwd, env=env, start_new_session=True)
    out, err = bytearray(), bytearray()
    deadline = time.monotonic() + timeout
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(p.stdout, selectors.EVENT_READ, 'out')
            if p.stderr:
                sel.register(p.stderr, selectors.EVENT_READ, 'err')
            while sel.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(argv, timeout)
                for key, _ in sel.select(remaining):
                    chunk = os.read(key.fileobj.fileno(), 65536)
                    if not chunk:
                        sel.unregister(key.fileobj)
                    elif key.data == 'out':
                        if scan:
                            scan(chunk)
                        else:
                            out.extend(chunk[:max(0, 65536 - len(out))])
                    else:
                        err.extend(chunk)
                        del err[:-1024]
            p.wait(timeout=max(0.001, deadline - time.monotonic()))
    finally:
        # Also kill descendants retaining pipes after the immediate child exits.
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        p.wait()
        p.stdout.close()
        if p.stderr:
            p.stderr.close()
    return p.returncode, out.decode('utf-8', 'replace'), err.decode('utf-8', 'replace')


def probe_cmd(name, t):
    env = os.environ.copy()
    env.update(AW_SET=name, AW_TARGET=t['id'])
    try:
        rc, out, err = run_bounded(['/bin/sh', '-c', t['opts']['run']], t['timeout'],
                                   cwd=set_dir(name), env=env)
        if rc:
            return {'error': 'exit %s: %s' % (rc, err.strip())}
        line = next((line.strip() for line in out.splitlines() if line.strip()), '')
        parts = line.split(None, 1)
        word = parts[0].lower() if parts else ''
        detail = parts[1] if len(parts) > 1 else ''
        if word not in ('pending', 'running', 'suspended', 'done', 'failed', 'gone'):
            return {'error': 'unknown status: ' + line[:120]}
        return {'word': word, 'detail': detail.strip()[:200]}
    except Exception as e:
        return {'error': '%s: %s' % (type(e).__name__, str(e)[:160])}


def probe_docker(name, logs_since, now_t, rules):
    try:
        p = subprocess.run(['docker', 'inspect', '--type', 'container', name], capture_output=True,
                           text=True, timeout=30)
        if p.returncode != 0:
            if 'No such' in p.stderr:
                return {'missing': True}
            return {'error': p.stderr.strip()[:120]}
        d = json.loads(p.stdout)[0]
        st = d['State']
        o = {'Status': st.get('Status'), 'ExitCode': st.get('ExitCode'), 'OOMKilled': st.get('OOMKilled'),
             'StartedAt': st.get('StartedAt'), 'RestartCount': d.get('RestartCount', 0)}
    except Exception as e:
        return {'error': str(e)[:120]}
    if logs_since is not None:
        until = float('%.3f' % now_t)
        cmd = ['docker', 'logs', '--until', '%.3f' % until, name]
        if logs_since > 0:
            cmd[2:2] = ['--since', '%.3f' % logs_since]
        try:
            scanner = _probe_ns['_Scanner'](_probe_ns['_rules'](rules))
            rc, _, _ = run_bounded(cmd, 60, scan=scanner.feed, merge=True)
            if rc:
                o['logerr'] = 'docker logs exit %d' % rc
            else:
                logs = scanner.finish()
                if 'error' in logs:
                    o['logerr'] = logs['error']
                else:
                    o.update(logs=dict(logs, size=scanner.size, off=scanner.size, mtime=now()), until=until)
        except Exception as e:
            o['logerr'] = str(e)[:120]
    return o


def probe_pid(pid, want_start):
    start = process_start(pid)
    alive = process_alive(pid)
    return {'alive': alive and (want_start is None or start is None or want_start == start), 'start': start}


def process_start(pid):
    raw = read('/proc/%d/stat' % pid)
    if raw:
        try:
            return raw.rsplit(')', 1)[1].split()[19]
        except IndexError:
            return None
    if os.path.isdir('/proc'):
        return None
    try:
        p = subprocess.run(['ps', '-o', 'lstart=', '-p', str(pid)], capture_output=True,
                           text=True, timeout=3)
        return p.stdout.strip() if p.returncode == 0 and p.stdout.strip() else None
    except (OSError, subprocess.TimeoutExpired):
        return None


def process_alive(pid):
    raw = read('/proc/%s/stat' % pid)
    if raw:
        try:
            return raw.rsplit(')', 1)[1].split()[0] not in ('Z', 'X')
        except IndexError:
            pass
    try:
        os.kill(int(pid), 0)
        return True
    except PermissionError:
        return True
    except (ProcessLookupError, ValueError, TypeError):
        return False


def now():
    return time.time()


def hm(ts=None):
    return time.strftime('%H:%M', time.gmtime(ts if ts is not None else now()))


def dur(s):
    s = int(max(0, s))
    return '%dh%02dm' % (s // 3600, s % 3600 // 60) if s >= 3600 else ('%dm' % (s // 60) if s >= 60 else '%ds' % s)


def parse_dur(v):
    m = re.fullmatch(r'(\d+(?:\.\d+)?)([smhd]?)', v.strip())
    if not m:
        raise ValueError('bad duration %r' % v)
    return float(m.group(1)) * {'': 1, 's': 1, 'm': 60, 'h': 3600, 'd': 86400}[m.group(2)]


def slurm_secs(v):
    try:
        d = 0
        if '-' in v:
            d, v = v.split('-', 1)
        parts = [int(x) for x in v.split(':')]
        while len(parts) < 3:
            parts.insert(0, 0)
        return int(d) * 86400 + parts[0] * 3600 + parts[1] * 60 + parts[2]
    except Exception:
        return 0


def read(path, default=''):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return default


def write_atomic(path, text):
    tmp = '%s.tmp.%s.%d' % (path, socket.gethostname(), os.getpid())
    with open(tmp, 'w') as f:
        f.write(text)
    os.replace(tmp, path)


def lock_path(name):
    root = '/tmp/aw-%d' % os.getuid()
    try:
        os.mkdir(root, 0o700)
    except FileExistsError:
        pass
    st = os.lstat(root)
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) != 0o700:
        raise RuntimeError('unsafe lock directory: %s' % root)
    key = hashlib.sha256(os.path.realpath(DATA).encode()).hexdigest()[:20]
    return os.path.join(root, key + '-' + name + '.lock')


class HostMismatch(RuntimeError):
    pass


def ensure_data_host():
    os.makedirs(DATA, exist_ok=True)
    hostfile = os.path.join(DATA, 'host')
    try:
        with open(hostfile) as f:
            recorded = f.read().strip()
    except FileNotFoundError:
        recorded = ''
    if not recorded:
        tmp = os.path.join(DATA, '.host.%d.%s' % (os.getpid(), os.urandom(6).hex()))
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, 'w') as f:
                f.write(socket.gethostname() + '\n')
                f.flush()
                os.fsync(f.fileno())
            try:
                os.link(tmp, hostfile)
            except FileExistsError:
                pass
        finally:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
        with open(hostfile) as f:
            recorded = f.read().strip()
    if not recorded or recorded != socket.gethostname():
        raise HostMismatch('data directory belongs to host %r; use aw on that host or set a separate AW_DATA for this host' % recorded)
    return recorded


def check_data_host():
    recorded = read(os.path.join(DATA, 'host')).strip()
    if recorded and recorded != socket.gethostname():
        raise HostMismatch('data directory belongs to host %r; use aw on that host or set a separate AW_DATA for this host' % recorded)


def rehost_data():
    f = open(lock_path('daemon'), 'a+')
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise RuntimeError('daemon is running; stop it before rehosting data')
    try:
        try:
            os.unlink(os.path.join(DATA, 'host'))
        except FileNotFoundError:
            pass
        return ensure_data_host()
    finally:
        f.close()


def doctor():
    problems = 0
    print('Python: %s' % sys.version.split()[0])
    if sys.version_info < (3, 10):
        print('ERROR Python 3.10 or newer is required')
        problems += 1
    print('Data: %s' % os.path.realpath(DATA))
    try:
        print('Data host: %s' % ensure_data_host())
    except (OSError, RuntimeError) as e:
        print('ERROR data host: %s' % e)
        problems += 1
    try:
        lock_path('doctor')
        print('Lock directory: safe')
    except (OSError, RuntimeError) as e:
        print('ERROR lock directory: %s' % e)
        problems += 1
    if extra_error():
        print('ERROR ' + extra_error())
        problems += 1
    for directory in (DATA, SETS):
        if os.path.lexists(directory) and not private_stat(os.stat(directory) if directory == DATA else os.lstat(directory), directory=True):
            print('ERROR unsafe directory: %s; inspect contents, then chmod -R go-w %s' % (directory, DATA))
            problems += 1
    for name in list_sets():
        try:
            _, unsafe = targets_text(os.path.join(set_dir(name), 'targets'))
            targets, errors = parse_targets(os.path.join(set_dir(name), 'targets'))
            if any(t.get('extra_error') for t in targets):
                errors.append('errors.extra ignored: combined regex is invalid')
            if unsafe:
                print('ERROR unsafe targets chain: %s; inspect contents, then chmod -R go-w %s' % (', '.join(unsafe), DATA))
                problems += 1
            for error in errors:
                print('ERROR %s: %s' % (name, error))
                problems += 1
        except (OSError, ValueError) as e:
            print('ERROR %s: %s' % (name, e))
            problems += 1
    ssh = shutil.which(SSH[0]) if SSH else None
    print('SSH: %s' % (ssh or 'not found (needed only for remote targets)'))
    codex = shutil.which(CODEX_BIN) if not os.path.isabs(CODEX_BIN) else CODEX_BIN
    print('Codex binary: %s' % (codex if codex and os.path.isfile(codex) else 'not found'))
    if codex and os.path.isfile(codex):
        try:
            p = subprocess.run([codex, '--version'], capture_output=True, text=True, timeout=5)
            print('Codex version: %s' % ((p.stdout or p.stderr).strip() or 'unknown'))
        except (OSError, subprocess.TimeoutExpired) as e:
            print('Codex version: unavailable (%s)' % e)
    sock = os.path.expanduser('~/.codex/app-server-control/app-server-control.sock')
    print('Codex app server: %s' % ('socket present' if os.path.exists(sock) else 'socket missing'))
    print('Codex app-server version: not exposed by the control socket')
    return 1 if problems else 0


def locked(name):
    f = open(lock_path(name), 'a+')
    fcntl.flock(f, fcntl.LOCK_EX)
    return f


def current_identity(hook_session=None):
    if hook_session:
        return {'agent': 'claude', 'id': hook_session}
    explicit = os.environ.get('AW_SESSION', '')
    if explicit and ':' in explicit:
        agent, identity = explicit.split(':', 1)
        return {'agent': agent, 'id': identity}
    if explicit:
        return {'agent': 'claude', 'id': explicit}
    claude = os.environ.get('CLAUDE_CODE_SESSION_ID')
    if claude:
        return {'agent': 'claude', 'id': claude}
    codex = os.environ.get('CODEX_THREAD_ID')
    if codex:
        return {'agent': 'codex', 'id': codex}
    return {'agent': 'none', 'id': ''}


def initial_delivery(identity):
    if identity['agent'] == 'codex':
        return {'mode': 'push', 'adapter': 'codex', 'thread': identity['id'], 'host': socket.gethostname()}
    if identity['agent'] != 'none':
        return {'mode': 'pull', 'agent': identity['agent'], 'session': identity['id']}
    return {'mode': 'pull', 'agent': 'none'}


def delivery_belongs(delivery, identity, allow_unowned=False):
    if delivery.get('mode') == 'pull' and delivery.get('agent') == 'none':
        return identity['agent'] == 'none' or allow_unowned
    if identity['agent'] == 'codex':
        return (delivery.get('mode') == 'push' and delivery.get('adapter') == 'codex' and
                delivery.get('thread') == identity['id'])
    return (identity['agent'] != 'none' and delivery.get('mode') == 'pull' and
            delivery.get('agent') == identity['agent'] and delivery.get('session') == identity['id'])


def lease_name(identity, selected=None):
    if selected:
        delivery = delivery_for(selected)
        if delivery.get('agent') == 'none' and delivery_belongs(delivery, identity, allow_unowned=True):
            return 'set-' + selected
    if identity['agent'] == 'claude':
        return identity['id']
    if identity['agent'] == 'codex':
        return 'codex-' + identity['id']
    return 'set-' + selected if selected else None


def validate_set(name):
    if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}', name):
        raise ValueError('invalid set name %r' % name)
    return name


def set_dir(name):
    return os.path.join(SETS, validate_set(name))


def list_sets():
    try:
        return sorted(d for d in os.listdir(SETS) if re.fullmatch(r'[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}', d)
                      and os.path.isdir(set_dir(d)))
    except FileNotFoundError:
        return []


def owned_sets(identity):
    if identity['agent'] == 'none' or not identity['id']:
        return []
    return [s for s in list_sets() if delivery_belongs(delivery_for(s), identity)]


def delivery_for(name, check_command=False):
    path = os.path.join(set_dir(name), 'delivery')
    raw, unsafe = control_text(path, missing_ok=True) if check_command else (read(path), [])
    if raw:
        delivery = json.loads(raw)
        if (check_command and delivery.get('adapter') == 'command' and
                delivery.get('mode') == 'push' and delivery.get('host') == socket.gethostname() and unsafe):
            raise ValueError('unsafe command delivery file or directory chain: %s; inspect contents and ownership, then chmod -R go-w %s' % (', '.join(unsafe), DATA))
        return delivery
    legacy = read(os.path.join(set_dir(name), 'owner')).strip()
    if legacy:
        return {'mode': 'pull', 'agent': 'claude', 'session': legacy}
    return {'mode': 'pull', 'agent': 'none'}


def write_delivery(name, delivery):
    write_atomic(os.path.join(set_dir(name), 'delivery'), json.dumps(delivery, sort_keys=True) + '\n')


def strip_comment(line):
    quote, escaped, word_start = None, False, True
    for i, c in enumerate(line):
        if escaped:
            escaped, word_start = False, False
        elif c == '\\' and quote != "'":
            escaped, word_start = True, False
        elif quote:
            if c == quote:
                quote = None
        elif c in ('"', "'"):
            quote, word_start = c, False
        elif c == '#' and word_start:
            return line[:i]
        else:
            word_start = c.isspace()
    return line


def private_stat(st, directory=False):
    return ((stat.S_ISDIR(st.st_mode) if directory else stat.S_ISREG(st.st_mode)) and
            st.st_uid == os.getuid() and not st.st_mode & 0o022)


def control_text(path, missing_ok=False):
    """Check the directory chain and read/check a control file on one descriptor."""
    unsafe = []
    for directory in (DATA, SETS, os.path.dirname(path)):
        try:
            st = os.stat(directory) if directory == DATA else os.lstat(directory)
            if not private_stat(st, directory=True):
                unsafe.append(directory)
        except OSError:
            unsafe.append(directory)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        if missing_ok:
            return '', unsafe
        raise
    except OSError as e:
        if e.errno != errno.ELOOP:
            raise
        unsafe.append(path)
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError('%s must be a regular file' % path)
        if not private_stat(st):
            unsafe.append(path)
        with os.fdopen(fd, closefd=False) as f:
            text = f.read()
    finally:
        os.close(fd)
    return text, unsafe


def targets_text(path):
    return control_text(path, missing_ok=True)


def rules_for(opts, extra):
    err = opts.get('err', '|'.join(x for x in (DEFAULT_ERR, extra) if x))
    for preset in opts.get('preset', '').split(',') if opts.get('preset') else []:
        if preset not in PRESETS:
            raise ValueError('unknown error preset %r' % preset)
        err = '(?:%s)|(?:%s)' % (err, PRESETS[preset])
    if 'err+' in opts:
        err = '(?:%s)|(?:%s)' % (err, opts['err+'])
    rules = {k: v for k, v in (('err', err), ('done', opts.get('done')), ('note', opts.get('note'))) if v}
    # Warning filters are process-global on supported older Python versions.
    # Only validation on the main thread uses them; probe workers compile plainly.
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('error', DeprecationWarning)
            _probe_ns['_rules'](rules)
    except (re.error, OverflowError, RecursionError, ValueError, DeprecationWarning) as e:
        raise re.error(str(e)) from e
    return rules


def extra_error():
    try:
        rules_for({}, ERR_EXTRA)
    except re.error as e:
        return 'errors.extra ignored: %s' % e
    return ''


def parse_targets(path):
    """Return (targets, errors). One target per line: <kind>:<id> [key=value ...]."""
    targets, errors, seen = [], [], set()
    text, unsafe = targets_text(path)
    for i, raw in enumerate(text.splitlines(), 1):
        line = strip_comment(raw).strip()
        if not line:
            continue
        try:
            tok = shlex.split(line)
            spec, opts = tok[0], {}
            for t in tok[1:]:
                k, eq, v = t.partition('=')
                if not eq or k not in OPTS:
                    raise ValueError('bad option %r (known: %s)' % (t, ','.join(sorted(OPTS))))
                opts[k] = v
            kind, _, ident = spec.partition(':')
            alias = kind if kind not in LOCAL_KINDS and kind in HOSTS else None
            if kind not in LOCAL_KINDS and alias is None:
                raise ValueError('unknown kind %r (slurm|docker|pid|file|cmd|%s)' % (kind, '|'.join(sorted(HOSTS))))
            if not ident:
                raise ValueError('missing id after %s:' % kind)
            if kind in ('pid',) and not ident.isdigit():
                raise ValueError('pid must be numeric')
            if (kind == 'slurm' or alias) and not re.fullmatch(r'\d+(_\d+)?', ident):
                raise ValueError('slurm job id must be numeric')
            host = alias or opts.get('host', 'local')
            remote = alias is not None or ('host' in opts and (host != 'local' or host in HOSTS))
            if kind in ('docker', 'pid', 'cmd') and 'host' in opts:
                raise ValueError('host= is supported only for slurm and file targets')
            if kind != 'cmd' and any(k in opts for k in ('run', 'timeout')):
                raise ValueError('run= and timeout= are supported only for cmd targets')
            if kind == 'cmd':
                if not opts.get('run'):
                    raise ValueError('cmd requires run=')
                if unsafe:
                    raise ValueError('unsafe targets chain; inspect contents, then chmod go-w %s (directories: chmod -R go-w %s)' % (', '.join(unsafe), DATA))
            if remote and host not in HOSTS:
                raise ValueError('unknown host %r' % host)
            t = {'key': spec, 'kind': 'slurm' if alias else kind,
                 'id': ident, 'host': host, 'remote': remote, 'name': opts.get('name', spec), 'opts': opts,
                 'logs': [x for x in opts.get('log', '').split(',') if x and x != 'docker'],
                 'dlog': kind == 'docker' and 'docker' in opts.get('log', '').split(','),
                 'line': i}
            if kind == 'file':
                t['logs'] = [ident] + t['logs']
            for k in ('stall', 'max'):
                if k in opts:
                    t[k] = parse_dur(opts[k])
            t.setdefault('stall', STALL_DEFAULT if (t['logs'] or t['dlog']) else 0)
            t.setdefault('max', 0)
            if kind == 'cmd':
                t['timeout'] = parse_dur(opts.get('timeout', '30s'))
                if not 0 < t['timeout'] <= 100:
                    raise ValueError('cmd timeout must be > 0 and <= 100s')
            try:
                t['re'] = rules_for(opts, ERR_EXTRA if not extra_error() else '')
            except re.error:
                if 'err' in opts or not ERR_EXTRA:
                    raise
                t['re'] = rules_for(opts, '')
                t['extra_error'] = True
            if spec in seen:
                raise ValueError('duplicate target %s' % spec)
            seen.add(spec)
            targets.append(t)
        except Exception as e:
            errors.append('line %d: %s (%s)' % (i, e, raw.strip()[:80]))
    return targets, errors


class SetState:
    def __init__(self, name):
        self.name, self.dir = name, set_dir(name)
        self.st = json.loads(read(os.path.join(self.dir, 'state.json'), '{}') or '{}')
        self.st.setdefault('targets', {})
        self.st.setdefault('hosts', {})
        self.st['seq'] = max(int(self.st.get('seq', 0)), self._last_seq())
        self.new = []

    def _last_seq(self):
        last = 0
        try:
            with open(os.path.join(self.dir, 'events.log'), 'rb') as f:
                f.seek(0, os.SEEK_END)
                end = f.tell()
                f.seek(max(0, end - (64 << 10)))
                data = f.read()
        except FileNotFoundError:
            return last
        start = max(0, end - (64 << 10))
        if start:
            data = data.partition(b'\n')[2]
        lines = data.splitlines()
        if data and not data.endswith(b'\n'):
            lines = lines[:-1]
        for line in lines:
            try:
                last = max(last, json.loads(line)['seq'])
            except (ValueError, KeyError, TypeError):
                pass
        return last

    def emit(self, typ, t, msg):
        self.st['seq'] += 1
        ev = {'seq': self.st['seq'], 'ts': round(now(), 1), 'type': typ, 'cls': CLASS[typ],
              'name': t['name'] if isinstance(t, dict) else t, 'key': t['key'] if isinstance(t, dict) else '',
              'msg': ' / '.join(x.strip() for x in str(msg).splitlines() if x.strip())[:400]}
        self.new.append(ev)

    def flush(self):
        if self.new:
            with open(os.path.join(self.dir, 'events.log'), 'a') as f:
                f.write(''.join(json.dumps(e) + '\n' for e in self.new))
            self.new = []
        write_atomic(os.path.join(self.dir, 'state.json'), json.dumps(self.st))


def phase_slurm(state):
    if state in ('PENDING', 'REQUEUED', 'REQUEUE_HOLD', 'REQUEUE_FED', 'PREEMPTED'):
        return 'pending'
    if state in ('CONFIGURING', 'RUNNING', 'COMPLETING', 'STAGE_OUT', 'SIGNALING', 'RESIZING'):
        return 'running'
    if state in ('SUSPENDED', 'STOPPED'):
        return 'suspended'
    if state == 'GONE':
        return 'gone'
    return 'ended'


def update_logs(S, t, ts, files, now_t):
    """Apply only successfully scanned sources; results contain counts, never log bodies."""
    grew = False
    counts, examples = dict(done=0, note=0, err=0), {}
    fs = ts.setdefault('files', {})
    for path, r in (files or {}).items():
        if 'error' in r:
            continue
        prev = fs.get(path)
        size = r['size'] + (prev.get('size', 0) if prev and path == 'docker-logs' else 0)
        if prev is None or size != prev.get('size'):
            grew = grew or prev is not None or size > 0
        fs[path] = {'size': size, 'off': r['off'], 'mtime': r['mtime']}
        for kind, count in r['counts'].items():
            counts[kind] += count
            if count and (kind != 'err' or kind not in examples):
                examples[kind] = (path, r['examples'][kind])
    if grew:
        ts['last_growth'] = now_t
        if ts.get('stalled'):
            ts['stalled'] = False
            S.emit('RESUMED', t, 'log growth resumed')
    if counts['err']:
        n = counts['err']
        ts['err_total'] = ts.get('err_total', 0) + n
        path, line = examples['err']
        if now_t >= ts.get('err_cool_until', 0):
            S.emit('ERROR', t, '%d new match(es) in %s: %s' % (n, os.path.basename(path), line))
            ts['err_cool_until'] = now_t + ERRCOOL
        else:
            ts['err_sup'] = ts.get('err_sup', 0) + n
            ts['err_last'] = '%s: %s' % (os.path.basename(path), line)
    if ts.get('err_sup') and now_t >= ts.get('err_cool_until', 0):
        S.emit('ERROR', t, '+%d more match(es) during cooldown, last %s' % (ts['err_sup'], ts.get('err_last')))
        ts['err_sup'] = 0
        ts['err_cool_until'] = now_t + ERRCOOL
    if counts['done'] and not ts.get('done'):
        ts['done'] = True
        S.emit('DONE', t, 'done marker: %s' % examples['done'][1])
    if counts['note']:
        S.emit('NOTE', t, '%d line(s), last: %s' % (counts['note'], examples['note'][1]))


def check_timers(S, t, ts, now_t, logs_ok=True):
    if ts.get('phase') != 'running':
        return
    if logs_ok and t['stall'] > 0 and not ts.get('stalled'):
        lg = ts.get('last_growth') or ts.get('run_since') or now_t
        if now_t - lg >= t['stall']:
            ts['stalled'] = True
            nf = len([p for p in ts.get('files', {})])
            S.emit('STALL', t, 'no log growth for %s while running (%d log file(s) seen)' % (dur(now_t - lg), nf))
    if t['max'] > 0 and not ts.get('overdue'):
        rs = ts.get('run_since')
        if rs and now_t - rs >= t['max']:
            ts['overdue'] = True
            S.emit('OVERDUE', t, 'running %s > max=%s' % (dur(now_t - rs), dur(t['max'])))


def become_running(ts, now_t, ran=0):
    ts['run_since'] = now_t - ran
    ts['last_growth'] = max(ts.get('last_growth') or 0, now_t)
    ts['stalled'] = False


def eval_slurm(S, t, ts, o, now_t):
    if o is None or o.get('src') == 'error':
        return False
    state = o.get('JobState', 'UNKNOWN') if o['src'] != 'none' else 'GONE'
    nodes = o.get('NodeList', '') if o.get('NodeList') not in ('(null)', 'None assigned') else ''
    restarts = int(o.get('Restarts', 0) or 0)
    ph, first = phase_slurm(state), 'phase' not in ts
    ec = o.get('ExitCode', '')
    ran = slurm_secs(o.get('RunTime', '0'))
    if first:
        if ph == 'ended':
            S.emit('END' if state == 'COMPLETED' and ec in ('0:0', '') else 'FAIL', t,
                   'already finished: %s exit=%s %s' % (state, ec, nodes))
        elif ph == 'gone':
            S.emit('LOST', t, 'job id not found in Slurm (typo, or ended long ago)')
        else:
            S.emit('ADDED', t, '%s %s%s' % (state, nodes or 'reason=' + o.get('Reason', '?'),
                                           ' ran ' + dur(ran) if ran else ''))
            if ph == 'running':
                become_running(ts, now_t, ran)
    else:
        prev = ts['phase']
        if restarts > ts.get('restarts', 0):
            S.emit('REQUEUE', t, ('requeued (restart #%d), now %s %s' % (restarts, state, nodes)).strip())
        elif prev == 'running' and ph == 'pending':
            S.emit('REQUEUE', t, 'back to %s (reason=%s)' % (state, o.get('Reason', '?')))
        if ph == 'running' and prev != 'running':
            S.emit('START', t, 'running on %s' % nodes)
            become_running(ts, now_t, min(ran, POLL * 2))
        elif ph == 'running' and nodes and ts.get('nodes') and nodes != ts['nodes']:
            S.emit('STATE', t, 'nodes now %s' % nodes)
        if ph == 'suspended' and prev != 'suspended':
            S.emit('SUSPEND', t, state)
        if ph == 'ended':
            runtxt = ' after ' + dur(ran) if ran else ''
            S.emit('END' if state == 'COMPLETED' and ec in ('0:0', '') else 'FAIL', t,
                   '%s exit=%s%s %s' % (state, ec, runtxt, nodes or ts.get('nodes', '')))
        if ph == 'gone':
            S.emit('LOST', t, 'vanished from Slurm, final state unknown (last %s)' % ts.get('state'))
    ts.update(phase=ph, state=state, restarts=restarts)
    if nodes:
        ts['nodes'] = nodes
    return True


def eval_simple(S, t, ts, ph, state, now_t, end_type=None, end_msg='', restarted=False):
    """Shared transition logic for docker/pid/file. ph in pending|running|suspended|ended|gone."""
    first = 'phase' not in ts
    if first:
        if ph in ('ended', 'gone') and ph is not None:
            S.emit(end_type or 'LOST', t, 'already finished: ' + end_msg)
        else:
            S.emit('ADDED', t, state)
            if ph == 'running':
                become_running(ts, now_t)
    else:
        prev = ts['phase']
        if restarted or (prev == 'running' and ph == 'pending'):
            S.emit('REQUEUE', t, 'restarted, now ' + state)
        if ph == 'running' and prev != 'running':
            S.emit('START', t, state)
            become_running(ts, now_t)
        if ph == 'suspended' and prev != 'suspended':
            S.emit('SUSPEND', t, state)
        if ph in ('ended', 'gone') and prev not in ('ended', 'gone'):
            S.emit(end_type or 'LOST', t, end_msg)
    ts.update(phase=ph, state=state)


TERMINAL = ('ended', 'gone')


def done_for_good(ts):
    return ts.get('phase') in TERMINAL and now() - ts.get('ended_at', now()) >= GRACE


def file_task(t):
    return ('host', t['host']) if t['remote'] else ('local', 'logs')


def state_task(name, t):
    if t['kind'] in ('docker', 'cmd', 'pid'):
        return ('target', name, t['key'])
    if t['kind'] == 'slurm' and not t['remote']:
        return ('local', 'slurm')
    return file_task(t)


def probe_label(task):
    if task[0] == 'local':
        return 'local' if task[1] == 'logs' else 'slurm'
    return task[1] if task[0] == 'host' else task[2]


def probe_health_key(task):
    return 'host:' + task[1] if task[0] == 'host' else probe_label(task)


def probe_error(result):
    if 'error' in result:
        return result['error'] or 'probe failed'
    slurm = list(result.get('slurm', {}).values())
    if slurm and all(v.get('src') == 'error' for v in slurm):
        return slurm[0].get('err') or 'Slurm queries failed'
    return None


class Daemon:
    def __init__(self):
        self.stop = False
        self.workers = {}
        self.workers_lock = threading.Lock()
        self.probes = {}
        self.slurm_attempts = {}

    def run(self):
        ensure_data_host()
        os.makedirs(SETS, exist_ok=True)
        lockp = lock_path('daemon')
        self.lockf = open(lockp, 'a+')
        try:
            fcntl.flock(self.lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print('another daemon holds %s' % lockp, flush=True)
            return
        record_start()
        write_atomic(os.path.join(DATA, 'daemon.pid'), '%d %s %s\n' % (os.getpid(), socket.gethostname(), POLL))
        signal.signal(signal.SIGTERM, lambda *a: setattr(self, 'stop', True))
        threading.Thread(target=self.push_scheduler, daemon=True).start()
        print('%s daemon start pid=%d poll=%ss data=%s' % (hm(), os.getpid(), POLL, DATA), flush=True)
        while not self.stop:
            t0 = now()
            try:
                self.poll()
                write_atomic(os.path.join(DATA, 'daemon.poll'), '%d %.6f\n' % (os.getpid(), now()))
            except Exception:
                print(traceback.format_exc(), flush=True)
            while not self.stop and now() - t0 < POLL:
                time.sleep(min(1, POLL))

    def push_scheduler(self):
        while not self.stop:
            for name in list_sets():
                try:
                    try:
                        d = delivery_for(name, check_command=True)
                    except (OSError, ValueError):
                        # Let the locked delivery path persist the fatal configuration error.
                        d = {'mode': 'push', 'host': socket.gethostname()}
                    if d.get('mode') != 'push' or d.get('host') != socket.gethostname():
                        continue
                    with self.workers_lock:
                        if name in self.workers:
                            continue
                        worker = threading.Thread(target=self.push_worker, args=(name,), daemon=True)
                        self.workers[name] = worker
                        worker.start()
                except (OSError, ValueError):
                    continue
            time.sleep(5)

    def push_worker(self, name):
        try:
            deliver_push(name)
        except Exception:
            traceback.print_exc()
        finally:
            with self.workers_lock:
                self.workers.pop(name, None)

    def poll(self):
        sets = []
        for name in list_sets():
            tp = os.path.join(set_dir(name), 'targets')
            logp = os.path.join(set_dir(name), 'events.log')
            recovered = False
            try:
                with open(logp, 'rb+') as f:
                    f.seek(0, os.SEEK_END)
                    if f.tell():
                        f.seek(-1, os.SEEK_END)
                        if f.read(1) != b'\n':
                            f.seek(0, os.SEEK_END)
                            f.write(b'\n')
                            f.flush()
                            os.fsync(f.fileno())
                            recovered = True
            except FileNotFoundError:
                pass
            S = SetState(name)
            if recovered:
                S.emit('CONFIG', name, 'incomplete final event line isolated during recovery')
            try:
                targets, errors = parse_targets(tp)
            except (OSError, ValueError) as e:
                message = 'cannot read targets: %s: %s' % (type(e).__name__, e)
                if S.st.get('targets_read_error') != message:
                    S.emit('CONFIG', name, message)
                S.st['targets_read_error'] = message
                S.flush()
                continue
            S.st.pop('targets_read_error', None)
            ekey = hashlib.md5('|'.join(sorted(e.split(': ', 1)[-1] for e in errors)).encode()).hexdigest()
            if errors and S.st.get('cfg_reported') != ekey:
                S.emit('CONFIG', name, 'targets file errors: ' + '; '.join(errors))
            S.st['cfg_reported'] = ekey if errors else ''
            if (extra_error() or any(t.get('extra_error') for t in targets)) and not S.st.get('extra_reported'):
                S.emit('CONFIG', name, extra_error() or 'errors.extra ignored: combined regex is invalid')
                S.st['extra_reported'] = True
            keys = {t['key'] for t in targets}
            for k in list(S.st['targets']):
                if k not in keys:
                    del S.st['targets'][k]
            live = [t for t in targets if not done_for_good(S.st['targets'].get(t['key'], {}))]
            sets.append((S, live))

        groups, tasks, pids = {}, {}, {}
        # Snapshot before any task can read exit codes or completion markers.
        for S, live in sets:
            for t in live:
                if t['kind'] == 'pid':
                    ts = S.st['targets'].get(t['key'], {})
                    pids[state_task(S.name, t)] = probe_pid(int(t['id']), ts.get('pstart'))
        poll_now = now()
        for S, live in sets:
            for t in live:
                ts = S.st['targets'].setdefault(t['key'], {})
                def group(label):
                    return groups.setdefault(label, {'slurm': [], 'files': [], 'rc': {}})
                if t['kind'] == 'slurm' and ts.get('phase') not in TERMINAL:
                    g = group(state_task(S.name, t))
                    if t['id'] not in g['slurm']:
                        g['slurm'].append(t['id'])
                if t['logs']:
                    group(file_task(t))['files'].append({'key': '%s|%s' % (S.name, t['key']), 'globs': t['logs'],
                        'offs': {p: v['off'] for p, v in ts.get('files', {}).items()},
                        'from': t['opts'].get('from', 'start'), 're': t['re']})
                if t['opts'].get('rc'):
                    group(('local', 'logs'))['rc']['%s|%s' % (S.name, t['key'])] = t['opts']['rc']
                if t['kind'] == 'docker':
                    since = None
                    if t['dlog']:
                        since = ts.get('dlog_t', 0 if t['opts'].get('from', 'start') == 'start' else poll_now)
                    tasks[state_task(S.name, t)] = (probe_docker, (t['id'], since, poll_now, t['re']))
                if t['kind'] == 'cmd' and ts.get('phase') not in TERMINAL:
                    tasks[state_task(S.name, t)] = (probe_cmd, (S.name, t))
        for label, spec in groups.items():
            spec['attempts'] = dict(self.slurm_attempts.get(label, {}))
            if label[0] == 'local':
                spec.update(scontrol=os.environ.get('AW_SCONTROL', 'scontrol'), sacct=os.environ.get('AW_SACCT', 'sacct'))
                tasks[label] = (probe_local, (spec,))
            else:
                tasks[label] = (probe_remote, (HOSTS[label[1]], spec))
        results, errs = self.probe_phase(tasks)
        for label in groups:
            self.slurm_attempts.setdefault(label, {}).update(results.get(label, {}).get('attempted', {}))
        now_t = now()

        for S, live in sets:
            try:
                self.eval_set(S, live, results, errs, now_t, pids)
            except Exception:
                tb = traceback.format_exc()
                print(tb, flush=True)
                if now_t - S.st.get('int_err_at', 0) > 3600:
                    S.st['int_err_at'] = now_t
                    S.emit('CONFIG', S.name, 'internal error in daemon: %s' % tb.strip().splitlines()[-1][:200])
            S.flush()

    def probe_phase(self, tasks):
        # Every invocation owns its result container. Previous invocations cannot publish here.
        results, errs = {}, {}
        deadline = time.monotonic() + PROBE_TIMEOUT
        mutex = threading.Lock()

        def run(key, fn, args):
            try:
                value = fn(*args)
                error = None
                if fn is probe_remote:
                    value, error = value
                if value is None:
                    raise RuntimeError(error or 'probe returned no result')
                error = error or probe_error(value)
            except Exception as e:
                value, error = None, str(e)[:160] or type(e).__name__
            with mutex:
                if time.monotonic() <= deadline:
                    if value is not None:
                        results[key] = value
                    if error:
                        errs[key] = error

        self.probes = {key: worker for key, worker in self.probes.items() if worker.is_alive()}
        current = {}
        for key, (fn, args) in tasks.items():
            previous = self.probes.get(key)
            if previous and previous.is_alive():
                errs[key] = 'previous probe still running'
                continue
            worker = threading.Thread(target=run, args=(key, fn, args), daemon=True)
            self.probes[key] = current[key] = worker
            worker.start()
        for worker in current.values():
            worker.join(max(0, deadline - time.monotonic()))
        with mutex:
            for key in tasks:
                if key not in results and key not in errs:
                    errs[key] = 'probe deadline exceeded'
            # Snapshot under the publication lock; late results are never evaluated.
            return dict(results), dict(errs)

    def host_status(self, S, task, ok, err, now_t, users):
        label, hkey = probe_label(task), probe_health_key(task)
        h = S.st['hosts'].setdefault(hkey, {})
        if ok:
            if h.get('reported'):
                S.emit('REACH', label, 'reachable again after %s' % dur(now_t - h['down_since']))
            S.st['hosts'][hkey] = {}
            return
        h.setdefault('down_since', now_t)
        h['err'] = err
        if not h.get('reported') and now_t - h['down_since'] >= UNREACH:
            h['reported'] = True
            frozen = ' (%d target(s) frozen)' % len(users) if users else ''
            S.emit('UNREACH', label, '%s for %s%s: %s' % ('unreachable' if users else 'probe failing',
                                                          dur(now_t - h['down_since']), frozen, err))

    def eval_set(self, S, live, results, errs, now_t, pids):
        health = {}
        for t in live:
            ts = S.st['targets'].setdefault(t['key'], {})
            key = '%s|%s' % (S.name, t['key'])
            k = t['kind']
            ftask, stask = file_task(t), state_task(S.name, t)
            file_res = results.get(ftask, {})
            files = file_res.get('files', {}).get(key) if t['logs'] else None
            file_error = None
            if t['logs']:
                if files is None:
                    file_error = errs.get(ftask) or 'log probe returned no result'
                else:
                    file_error = next((r['error'] or 'log read failed' for r in files.values() if 'error' in r), None)
            files_ok = not file_error
            rc_res = results.get(('local', 'logs'), {}).get('rc', {}).get(key)
            rc_error = None
            if t['opts'].get('rc'):
                rc_error = ((rc_res.get('error') or 'exit-code read failed') if rc_res is not None and 'error' in rc_res else
                            None if rc_res is not None else errs.get(('local', 'logs')) or 'exit-code probe returned no result')
            o = results.get(stask, {})
            state_error = None
            if k == 'slurm':
                o = o.get('slurm', {}).get(t['id'])
                state_ok = o is not None and o.get('src') != 'error'
                if not state_ok:
                    state_error = (o.get('err') or 'Slurm query failed') if o else errs.get(stask)
            elif k in ('docker', 'cmd'):
                state_ok = bool(o) and 'error' not in o
                if not state_ok:
                    state_error = o.get('error') or errs.get(stask) or 'state probe returned no result'
            elif k == 'file':
                state_ok = files is not None and 'error' not in files.get(t['id'], {})
            else:
                state_ok = True
            logs_ok = files_ok
            pid_result = pids[stask] if k == 'pid' else None
            pid_deferred = (k == 'pid' and not pid_result['alive'] and
                (('done' in t['re'] and not files_ok) or rc_error is not None))
            files = dict(files or {})
            docker_log_error = None
            if k == 'docker' and t['dlog']:
                logs_ok = logs_ok and 'logs' in o
                if 'logs' in o:
                    files['docker-logs'] = o['logs']
                    ts['dlog_t'] = o['until']
                else:
                    docker_log_error = o.get('logerr') or errs.get(stask) or 'docker logs unavailable'
            update_logs(S, t, ts, files, now_t)
            components = []
            if t['logs']:
                components.append((ftask, file_error,
                    (k == 'file' and not state_ok) or (pid_deferred and 'done' in t['re'] and not files_ok)))
            if t['opts'].get('rc'):
                components.append((('local', 'logs'), rc_error, pid_deferred and rc_error is not None))
            if (k in ('slurm', 'cmd') and ts.get('phase') not in TERMINAL) or k == 'docker':
                components.append((stask, state_error or docker_log_error, not state_ok))
            for task, error, frozen in components:
                h = health.setdefault(task, {'error': None, 'users': set()})
                h['error'] = h['error'] or error
                if error and frozen and ts.get('phase') not in TERMINAL:
                    h['users'].add(t['key'])
            if ts.get('phase') in TERMINAL:
                continue
            if not state_ok:
                # Logs can still advance even if the independent state probe failed.
                continue
            if k == 'slurm':
                eval_slurm(S, t, ts, o, now_t)
            elif k == 'cmd':
                word = o['word']
                ph = {'done': 'ended', 'failed': 'ended', 'gone': 'gone'}.get(word, word)
                typ = {'done': 'END', 'failed': 'FAIL', 'gone': 'LOST'}.get(word)
                state = word + (': ' + o['detail'] if o['detail'] else '')
                eval_simple(S, t, ts, ph, state, now_t, typ, state)
            elif k == 'docker':
                if o.get('missing'):
                    if ts.get('seen'):
                        eval_simple(S, t, ts, 'gone', 'removed', now_t, 'LOST', 'container removed (exit code unknown)')
                    else:
                        eval_simple(S, t, ts, 'pending', 'not created yet', now_t)
                else:
                    ts['seen'] = True
                    state = o['Status']
                    ph = {'created': 'pending', 'running': 'running', 'restarting': 'running', 'paused': 'suspended',
                          'exited': 'ended', 'dead': 'ended', 'removing': 'ended'}.get(state, 'running')
                    restarted = 'phase' in ts and (o['RestartCount'] > ts.get('restarts', 0) or
                        (ts.get('started') and o['StartedAt'] != ts['started'] and ph == 'running'))
                    bad = o['ExitCode'] != 0 or o['OOMKilled']
                    msg = 'exited code=%s oom=%s' % (o['ExitCode'], o['OOMKilled'])
                    eval_simple(S, t, ts, ph, state, now_t, 'FAIL' if bad else 'END', msg, restarted)
                    ts.update(restarts=o['RestartCount'], started=o['StartedAt'])
            elif k == 'pid':
                o = pid_result
                if o['alive']:
                    ts['pstart'] = o['start']
                    eval_simple(S, t, ts, 'running', 'alive', now_t)
                else:
                    if pid_deferred:
                        continue
                    rc = rc_res.get('value', '') if rc_res else ''
                    if rc:
                        typ, msg = ('END' if rc == '0' else 'FAIL'), 'exited rc=%s' % rc
                    elif 'done' in t['re']:
                        typ = 'END' if ts.get('done') else 'FAIL'
                        msg = 'exited after done marker' if ts.get('done') else 'exited WITHOUT done marker'
                    else:
                        typ, msg = 'END', 'exited (exit code unknown)'
                    eval_simple(S, t, ts, 'ended', 'exited', now_t, typ, msg)
            elif k == 'file':
                exists = t['id'] in files
                if ts.get('done'):
                    ts.update(phase='ended', state='done')
                elif exists:
                    eval_simple(S, t, ts, 'running', 'growing', now_t)
                elif ts.get('phase') == 'running':
                    eval_simple(S, t, ts, 'gone', 'missing', now_t, 'LOST', 'file disappeared')
                else:
                    eval_simple(S, t, ts, 'pending', 'not created yet', now_t)
            check_timers(S, t, ts, now_t, logs_ok)
            ts['seen_at'] = now_t
            if ts.get('phase') in TERMINAL:
                ts.setdefault('ended_at', now_t)
        for task, h in health.items():
            self.host_status(S, task, not h['error'], h['error'], now_t, h['users'])


def daemon_alive():
    try:
        f = open(lock_path('daemon'), 'a+')
    except OSError as e:
        return False, str(e)
    try:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            info = read(os.path.join(DATA, 'daemon.pid')).split()
            return True, ('pid %s on %s' % (info[0], info[1])) if len(info) > 1 else 'lock held'
        fcntl.flock(f, fcntl.LOCK_UN)
        return False, 'not running'
    finally:
        f.close()


def progress_time(filename):
    try:
        return float(read(os.path.join(DATA, filename)).split()[-1])
    except (ValueError, IndexError):
        return 0


def record_start():
    with locked('daemon-start'):
        poll = progress_time('daemon.poll')
        start = progress_time('daemon.start')
        if start <= poll:
            write_atomic(os.path.join(DATA, 'daemon.start'), '%.6f\n' % now())


def daemon_health(error=None):
    alive, why = daemon_alive()
    fields = read(os.path.join(DATA, 'daemon.pid')).split()
    pid = fields[0] if fields else '?'
    try:
        interval = float(fields[2]) if len(fields) > 2 else POLL
    except ValueError:
        interval = POLL
    poll, start = progress_time('daemon.poll'), progress_time('daemon.start')
    reference = max(poll, start)
    age = dur(now() - poll) + ' ago' if poll else 'never'
    threshold = max(envf('AW_STUCK', 600), interval + 240)
    unhealthy = bool(error) or now() - reference > threshold
    if not unhealthy:
        text = ('alive (pid %s, last poll %s)' % (pid, age) if alive else
                '%s (last poll %s)' % ('starting' if start > poll else 'not running', age))
        return {'unhealthy': False, 'episode': reference, 'text': text}
    status = 'STUCK' if alive and not error else 'DOWN'
    if status == 'STUCK':
        text = 'STUCK (pid %s, no completed poll for %s); kill -KILL %s, then aw ensure' % (pid, dur(now() - reference), pid)
    else:
        text = 'DOWN (last poll %s); inspect daemon.log, then aw ensure' % age
    if error:
        text += ': ' + str(error)
    return {'unhealthy': True, 'episode': reference, 'text': text, 'error': error}


def ensure_health():
    try:
        ensure_daemon()
    except HostMismatch:
        raise
    except (OSError, RuntimeError) as e:
        return daemon_health(str(e))
    return daemon_health()


def host_diagnostic(identity, error):
    # Local-only: never create a shared lease, health marker or cursor here.
    key = hashlib.sha256((identity['agent'] + ':' + identity['id'] + ':' + socket.gethostname()).encode()).hexdigest()
    with locked('host-' + key):
        marker = lock_path('host-' + key) + '.reported'
        if os.path.exists(marker):
            return None
        write_atomic(marker, 'reported\n')
        return '[aw] WARNING daemon DOWN: %s' % error


def ensure_daemon():
    ensure_data_host()
    ok, why = daemon_alive()
    if ok:
        return False
    os.makedirs(DATA, exist_ok=True)
    record_start()
    log = open(os.path.join(DATA, 'daemon.log'), 'a')
    if log.tell() > 5 << 20:
        log.truncate(0)
    with log:
        subprocess.Popen([sys.executable, os.path.realpath(__file__), 'daemon'], stdin=subprocess.DEVNULL,
                         stdout=log, stderr=log, start_new_session=True, close_fds=True, cwd='/',
                         env=dict(os.environ, AW_DATA=DATA))
    return True


def load_events(name, after):
    out = []
    path = os.path.join(set_dir(name), 'events.log')
    seq, offset = after if isinstance(after, tuple) else (after, 0)
    try:
        size = os.path.getsize(path)
        if offset > size:
            offset = 0
        with open(path, 'rb') as f:
            f.seek(offset)
            while True:
                start = f.tell()
                line = f.readline()
                if not line or not line.endswith(b'\n'):
                    break
                end = f.tell()
                try:
                    e = json.loads(line.decode('utf-8'))
                except (ValueError, UnicodeError):
                    continue
                if e['seq'] > seq:
                    e['_offset'] = end
                    out.append(e)
    except FileNotFoundError:
        pass
    return out


def ack_cursor(name):
    try:
        fields = read(os.path.join(set_dir(name), 'acked'), '0').split()
        return int(fields[0]), int(fields[1]) if len(fields) > 1 else 0
    except ValueError:
        return 0, 0


def ack(name, seq, offset=0):
    if seq > ack_cursor(name)[0]:
        write_atomic(os.path.join(set_dir(name), 'acked'), '%d %d\n' % (seq, offset))


def ack_events(name, events):
    if events:
        last = max(events, key=lambda e: e['seq'])
        ack(name, last['seq'], last.get('_offset', 0))


def plan(pending, now_t):
    due = [e['ts'] + SETTLE[e['cls']] for e in pending if e['cls'] != 'info']
    return list(pending) if due and now_t >= min(due) else None


def deliver_pull(sets, identity, mode, heartbeat=False, quiet_for=None, allow_unowned=False,
                 lease=None, health=None, selected_set=None):
    with ExitStack() as stack:
        for name in sorted(sets):
            stack.enter_context(locked('set-' + name))
        valid, events = [], []
        for name in sets:
            delivery = delivery_for(name)
            if delivery.get('mode') != 'pull' or not delivery_belongs(delivery, identity, allow_unowned):
                continue
            valid.append(name)
            events.extend(dict(e, set=name) for e in load_events(name, ack_cursor(name)))
        if not valid:
            return None
        if lease:
            key, token = lease
            stack.enter_context(locked('lease-' + key))
            if read(os.path.join(LEASES, key)).strip() != token:
                return None
        warning = None
        if health and lease and any(active_count(name) for name in valid):
            current = daemon_health(health.get('error'))
            if current['unhealthy'] and current['episode'] == health['episode']:
                marker = os.path.join(DATA, 'health', lease[0])
                episode = str(current['episode'])
                if read(marker).strip() != episode:
                    os.makedirs(os.path.dirname(marker), exist_ok=True)
                    write_atomic(marker, episode + '\n')
                    warning = '[aw] WARNING daemon ' + current['text']
        batch = plan(events, now())
        if batch is None and not heartbeat and not warning:
            return None
        selected = batch if batch is not None else events
        text = digest(valid, selected, quiet_for if heartbeat and batch is None else None, mode,
                      selected_set=selected_set)
        if warning:
            text = warning + '\n' + text
        log_delivery(identity['id'], mode, text)
        for name in valid:
            ack_events(name, [e for e in selected if e['set'] == name])
        return text


def fmt_event(e, multi=False):
    seq = '#%d%s' % (e['seq'], '@' + e['set'] if multi and e.get('set') else '')
    return '%s %s %s %s: %s' % (seq, hm(e['ts']), e['type'], e['name'], e['msg'])


def status_lines(name):
    full = json.loads(read(os.path.join(set_dir(name), 'state.json'), '{}') or '{}')
    st, hosts = full.get('targets', {}), full.get('hosts', {})
    try:
        targets, errors = parse_targets(os.path.join(set_dir(name), 'targets'))
    except (OSError, ValueError) as e:
        act, done = [], []
        for key, ts in st.items():
            (done if done_for_good(ts) else act).append('%s %s (targets unreadable)' % (key, ts.get('state', 'unprobed')))
        return act, done, ['cannot read targets: %s' % e]
    t_now, act, done = now(), [], []
    for t in targets:
        ts = st.get(t['key'], {})
        ph = ts.get('phase', 'new')
        tasks = []
        if t['logs']:
            tasks.append(file_task(t))
        if t['opts'].get('rc') and ('local', 'logs') not in tasks:
            tasks.append(('local', 'logs'))
        if t['kind'] in ('slurm', 'docker', 'cmd') and state_task(name, t) not in tasks:
            tasks.append(state_task(name, t))
        s = '%s %s' % (t['name'], ts.get('state', 'unprobed'))
        for task in tasks:
            hs = hosts.get(probe_health_key(task), {})
            if 'down_since' in hs:
                s += ' (%s probe failing %s: %s)' % (probe_label(task), dur(t_now - hs['down_since']), hs.get('err', '?'))
        if ph in TERMINAL and not done_for_good(ts):
            s += ' (ended; tailing logs)'
        if ph == 'running' and ts.get('run_since'):
            s += ' %s' % dur(t_now - ts['run_since'])
        if ts.get('last_growth') and (t['logs'] or t['dlog']):
            s += ' log+%s ago' % dur(t_now - ts['last_growth'])
        if ts.get('stalled'):
            s += ' STALLED'
        if ts.get('err_total'):
            s += ' err=%d' % ts['err_total']
        (done if done_for_good(ts) else act).append(s)
    return act, done, errors


def active_count(name):
    act, _, _ = status_lines(name)
    return len(act)


def digest(sets, evs, quiet_for=None, mode='hook', selected_set=None):
    out = []
    if evs:
        urg = sum(1 for e in evs if e['cls'] == 'urgent')
        if quiet_for is not None:
            out.append('[aw %sZ] heartbeat after %s; %d pending event(s), not yet due:'
                       % (hm(), dur(quiet_for), len(evs)))
        else:
            out.append('[aw %sZ] %d event(s)%s' % (hm(), len(evs), ', %d urgent' % urg if urg else ''))
        multi = len({e.get('set') for e in evs}) > 1
        for e in sorted(evs, key=lambda e: e['ts'])[:30]:
            out.append(fmt_event(e, multi))
        if len(evs) > 30:
            out.append('... +%d more (aw log)' % (len(evs) - 30))
    elif quiet_for is not None:
        out.append('[aw %sZ] QUIET: no events for %s (heartbeat)' % (hm(), dur(quiet_for or 0)))
    for name in sets:
        act, done, _ = status_lines(name)
        if act or done:
            out.append('active[%s]: %s' % (name, ' | '.join(act[:8]) + (' | +%d more' % (len(act) - 8) if len(act) > 8 else '') if act else 'none'))
    out.append('daemon: ' + daemon_health()['text'])
    if mode == 'wait':
        out.append('re-run: %s wait%s' % (os.path.realpath(__file__),
                                        ' --set ' + selected_set if selected_set else ''))
    return '\n'.join(out)


def log_delivery(sid, mode, text):
    try:
        with open(os.path.join(DATA, 'deliveries.log'), 'a') as f:
            f.write('== %s %s session=%s\n%s\n' % (time.strftime('%F %T', time.gmtime()), mode, sid[:8], text))
    except OSError:
        pass


def render_batch(name, events, limit=4096, health=None):
    if not events:
        return '[aw] set %s WARNING daemon %s' % (name, (health or daemon_health())['text'])
    first, last = min(e['seq'] for e in events), max(e['seq'] for e in events)
    heading = '[aw] set %s #%d–#%d' % (name, first, last)
    footer = '\ndaemon: ' + daemon_health()['text']
    limit -= len(footer.encode('utf-8'))
    rows = [fmt_event(e) for e in sorted(events, key=lambda e: e['seq'])]
    out = heading
    for index, row in enumerate(rows):
        candidate = out + '\n' + row
        omitted = len(rows) - index - 1
        reserve = len(('\n+%d more (aw log)' % omitted).encode('utf-8')) if omitted else 0
        if len(candidate.encode('utf-8')) + reserve <= limit:
            out = candidate
            continue
        suffix = '\n+%d more (aw log)' % (len(rows) - index)
        room = limit - len((out + suffix).encode('utf-8'))
        if room >= 1:
            raw = row.encode('utf-8')[:room - 1]
            while True:
                try:
                    fragment = raw.decode('utf-8')
                    break
                except UnicodeDecodeError:
                    raw = raw[:-1]
            if fragment:
                out += '\n' + fragment
        out += suffix
        break
    return out + footer


def delivery_status(name):
    state = delivery_state(name)
    if state.get('paused'):
        return 'DELIVERY PAUSED: %s' % state.get('last_error', 'fatal adapter error')
    since = state.get('fail_since')
    if since and now() - since >= 1800:
        return 'DELIVERY FAILING since %s: %s' % (hm(since), state.get('last_error', 'delivery retry'))
    return ''


def deliver_codex(delivery, batch):
    text = batch['text']
    try:
        p = subprocess.run([CODEX_BIN, 'queue', '--remote', 'unix://', '--resume', '--thread',
                            delivery['thread'], '--message', text], capture_output=True, text=True,
                           timeout=45)
    except subprocess.TimeoutExpired:
        return 'retry', 'codex queue timed out'
    except OSError as e:
        return 'retry', str(e)[:200]
    output = (p.stdout or '') + (p.stderr or '')
    match = re.search(r'Queued message (\S+)', output)
    if p.returncode == 0 and match:
        with open(os.path.join(DATA, 'deliveries.log'), 'a') as f:
            f.write('%s codex %s %s\n' % (time.strftime('%F %T', time.gmtime()), delivery['thread'], match.group(1)))
        return 'ok', match.group(1)
    if re.search(r'no rollout found for thread id|is archived', output, re.I):
        return 'fatal', output.strip()[-300:] or 'Codex thread unavailable'
    return 'retry', output.strip()[-300:] or 'Codex queue failed with rc=%d' % p.returncode


def deliver_command(name, delivery, batch):
    timeout = float(delivery.get('timeout', 60))
    outbox = os.path.join(set_dir(name), 'outbox')
    os.makedirs(outbox, mode=0o700, exist_ok=True)
    os.chmod(outbox, 0o700)
    path = os.path.join(outbox, 'events.json')
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, 'w') as f:
        json.dump([{k: v for k, v in event.items() if k != '_offset'}
                   for event in batch['events']], f, ensure_ascii=False)
        f.write('\n')
    env = os.environ.copy()
    env.update(AW_SET=name, AW_SEQ_FIRST=str(batch['first']), AW_SEQ_LAST=str(batch['last']), AW_EVENTS_FILE=path)
    try:
        p = subprocess.run(delivery['argv'], input=batch['text'], capture_output=True, text=True,
                           cwd=set_dir(name), env=env, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 'retry', 'command timed out after %s seconds' % timeout
    except OSError as e:
        return 'fatal', str(e)[:200]
    if p.returncode == 0:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        return 'ok', ''
    if p.returncode == 75:
        return 'retry', (p.stderr or 'command requested retry').strip()[-300:]
    return 'fatal', (p.stderr or 'command exited %d' % p.returncode).strip()[-300:]


def delivery_state(name):
    try:
        return json.loads(read(os.path.join(set_dir(name), 'delivery_state.json'), '{}') or '{}')
    except ValueError:
        return {}


def deliver_push(name, health=None):
    with locked('set-' + name):
        state = delivery_state(name)
        if state.get('paused') or now() < state.get('next_try', 0):
            return
        try:
            delivery = delivery_for(name, check_command=True)
        except (OSError, ValueError) as e:
            outcome, reason = 'fatal', 'delivery configuration: %s' % e
        else:
            if delivery.get('mode') != 'push' or delivery.get('host') != socket.gethostname():
                return
            marker = None
            if health:
                current = daemon_health(health.get('error'))
                if not current['unhealthy'] or current['episode'] != health['episode']:
                    return
                fingerprint = hashlib.sha256(json.dumps(delivery, sort_keys=True).encode()).hexdigest()
                marker = '%s %s' % (current['episode'], fingerprint)
                if read(os.path.join(set_dir(name), 'health')).strip() == marker:
                    return
                batch_events = []
            else:
                events = [dict(e, set=name) for e in load_events(name, ack_cursor(name))]
                batch_events = plan(events, now())
                if not batch_events:
                    return
            summary = render_batch(name, batch_events, health=current if health else None)
            batch = {'set': name, 'first': min((e['seq'] for e in batch_events), default=''),
                     'last': max((e['seq'] for e in batch_events), default=''), 'events': batch_events, 'text': summary}
            if delivery.get('adapter') == 'codex':
                outcome, reason = deliver_codex(delivery, batch)
            elif delivery.get('adapter') == 'command':
                outcome, reason = deliver_command(name, delivery, batch)
            else:
                outcome, reason = 'fatal', 'unknown adapter'
            if outcome == 'ok':
                if marker:
                    write_atomic(os.path.join(set_dir(name), 'health'), marker + '\n')
                ack_events(name, batch_events)
                write_atomic(os.path.join(set_dir(name), 'delivery_state.json'), '{}\n')
                return
        state.setdefault('fail_since', now())
        state['attempts'] = state.get('attempts', 0) + 1
        state['last_error'] = reason
        if outcome == 'fatal':
            state['paused'] = True
        else:
            delays = (60, 120, 240, 480, 960, 1800)
            state['next_try'] = now() + delays[min(state['attempts'] - 1, len(delays) - 1)]
        write_atomic(os.path.join(set_dir(name), 'delivery_state.json'), json.dumps(state) + '\n')


def find_claude_pid():
    pid = os.getppid()
    for _ in range(8):
        try:
            raw = read('/proc/%d/stat' % pid)
            if raw:
                fields = raw.rsplit(')', 1)[1].split()
                comm = read('/proc/%d/comm' % pid).strip()
                parent = int(fields[1])
            else:
                if os.path.isdir('/proc'):
                    return None
                p = subprocess.run(['ps', '-o', 'comm=', '-o', 'ppid=', '-p', str(pid)],
                                   capture_output=True, text=True, timeout=3)
                fields = p.stdout.split()
                if p.returncode or len(fields) < 2:
                    return None
                comm, parent = fields[0], int(fields[1])
            if os.path.basename(comm).lower() == 'claude':
                return pid, process_start(pid)
            pid = parent
        except (OSError, ValueError, IndexError, subprocess.TimeoutExpired):
            return None
        if pid <= 1:
            return None
    return None


def waiter(mode, identity, selected=None):
    """mode hook: exit 2 + stderr to wake Claude; mode wait: exit 0 + stdout."""
    if identity['agent'] == 'none' and not selected:
        print('aw: no session id (CLAUDE_CODE_SESSION_ID/AW_SESSION)', file=sys.stderr)
        return 0
    sets = [selected] if selected else owned_sets(identity)
    if selected and not os.path.isdir(set_dir(selected)):
        print('[aw] no such set: %s' % selected)
        return 0
    if selected and delivery_for(selected).get('mode') != 'pull':
        print('[aw] set uses push delivery', file=sys.stderr)
        return 0
    allow_unowned = bool(selected and delivery_for(selected).get('agent') == 'none')
    if selected and not delivery_belongs(delivery_for(selected), identity, allow_unowned=True):
        print('[aw] set is assigned to another delivery', file=sys.stderr)
        return 0
    if not sets:
        if mode == 'wait':
            print('[aw] nothing to watch for this session (no sets owned)')
        return 0
    try:
        check_data_host()
    except HostMismatch as e:
        text = host_diagnostic(identity, e)
        if text:
            print(text, file=sys.stderr if mode == 'hook' else sys.stdout, flush=True)
        return 2 if text and mode == 'hook' else 0
    os.makedirs(LEASES, exist_ok=True)
    key = lease_name(identity, selected)
    lease = os.path.join(LEASES, key)
    me = '%d %s %.0f %s %s' % (os.getpid(), socket.gethostname(), now(), mode, os.urandom(8).hex())
    with locked('lease-' + key):
        write_atomic(lease, me + '\n')
    cpid = find_claude_pid() if identity['agent'] == 'claude' and not allow_unowned else None
    t0, last_ensure, health = now(), float('-inf'), None
    while True:
        if read(lease).strip() != me:
            if mode == 'wait':
                print('[aw] superseded by a newer waiter; do not re-arm this one')
            return 0
        if selected and not delivery_belongs(delivery_for(selected), identity, allow_unowned=True):
            return 0
        if cpid and (not process_alive(cpid[0]) or
                     (cpid[1] is not None and process_start(cpid[0]) != cpid[1])):
            return 0
        sets = [selected] if selected else owned_sets(identity)
        evs = []
        for s in sets:
            evs += [dict(e, set=s) for e in load_events(s, ack_cursor(s))]
        nact = sum(active_count(s) for s in sets)
        if nact == 0 and all(e['cls'] == 'info' for e in evs):
            if mode == 'wait':
                print('[aw] nothing active and no pending events; not re-arming is fine')
            return 0
        fresh_health = False
        if nact > 0 and now() - last_ensure >= 30:
            try:
                health = ensure_health()
            except HostMismatch as e:
                text = host_diagnostic(identity, e)
                if text:
                    print(text, file=sys.stderr if mode == 'hook' else sys.stdout, flush=True)
                return 2 if text and mode == 'hook' else 0
            last_ensure = now()
            fresh_health = True
        due = plan(evs, now()) is not None
        fire = due or (now() - t0 >= HB and nact > 0) or (fresh_health and health['unhealthy'])
        if fire:
            heartbeat = not due and now() - t0 >= HB and nact > 0
            text = deliver_pull(sets, identity, mode, heartbeat, now() - t0, allow_unowned,
                                (key, me), health if nact > 0 and fresh_health else None,
                                selected_set=selected)
            if text is None:
                time.sleep(3 if POLL >= 10 else 1)
                continue
            if mode == 'hook':
                print(text, file=sys.stderr, flush=True)
                return 2
            print(text, flush=True)
            return 0
        time.sleep(3 if POLL >= 10 else 1)


def cmd_stream(identity, max_s):
    sets = owned_sets(identity)
    t0, last_ensure, episodes = now(), float('-inf'), set()
    print('[aw %sZ] stream start, sets=%s' % (hm(), ','.join(sets) or 'none'), flush=True)
    while now() - t0 < max_s:
        sets = owned_sets(identity)
        if any(active_count(s) for s in sets) and now() - last_ensure >= 30:
            try:
                health = ensure_health()
            except HostMismatch as e:
                text = host_diagnostic(identity, e)
                if text:
                    print(text, flush=True)
                return
            last_ensure = now()
            if health['unhealthy'] and health['episode'] not in episodes:
                print('[aw] WARNING daemon ' + health['text'], flush=True)
                episodes.add(health['episode'])
        else:
            try:
                check_data_host()
            except HostMismatch as e:
                text = host_diagnostic(identity, e)
                if text:
                    print(text, flush=True)
                return
        for s in sets:
            with locked('set-' + s):
                delivery = delivery_for(s)
                if delivery.get('mode') != 'pull' or not delivery_belongs(delivery, identity):
                    continue
                evs = load_events(s, ack_cursor(s))
                for e in evs:
                    print(fmt_event(e), flush=True)
                ack_events(s, evs)
        time.sleep(2)
    print('[aw %sZ] stream end after %s: re-arm the Monitor' % (hm(), dur(now() - t0)), flush=True)


def cmd_check(identity, selected=None):
    try:
        check_data_host()
    except HostMismatch as e:
        text = host_diagnostic(identity, e)
        if text:
            print(text)
        return
    sets = [selected] if selected else owned_sets(identity)
    try:
        health = ensure_health() if any(active_count(s) for s in sets) else daemon_health()
    except HostMismatch as e:
        text = host_diagnostic(identity, e)
        if text:
            print(text)
        return
    evs = []
    with ExitStack() as stack:
        for s in sorted(sets):
            stack.enter_context(locked('set-' + s))
        for s in sets:
            delivery = delivery_for(s)
            e = load_events(s, ack_cursor(s))
            if delivery.get('mode') == 'push':
                if delivery_belongs(delivery, identity):
                    evs.extend(dict(event, set=s) for event in e)
                continue
            if delivery_belongs(delivery, identity, allow_unowned=selected == s):
                evs.extend(dict(event, set=s) for event in e)
                ack_events(s, e)
    print(digest(sets, evs, None, 'check') if evs else '[aw %sZ] no pending events' % hm())
    for name in sets:
        state = delivery_status(name)
        if state:
            print(state)
    if not evs:
        for name in sets:
            act, done, errors = status_lines(name)
            print('active[%s]: %s' % (name, ' | '.join(act) or 'none'))
    key = lease_name(identity, selected)
    lease = read(os.path.join(LEASES, key)).split() if key else []
    armed = bool(lease) and lease[1] == socket.gethostname() and process_alive(lease[0])
    print('waiter: %s' % ('armed (%s, pid %s, since %s)' % (lease[3], lease[0], hm(float(lease[2]))) if armed
                          else 'NOT ARMED'))
    if not evs or health['unhealthy']:
        print('daemon: ' + health['text'])


def cmd_status(identity, all_sets, selected=None):
    try:
        check_data_host()
    except HostMismatch as e:
        print('daemon: DOWN: %s' % e)
        return
    print('daemon: %s  data=%s' % (daemon_health()['text'], DATA))
    names = list_sets() if all_sets else [selected] if selected else owned_sets(identity)
    for name in names:
        if not all_sets and not delivery_belongs(delivery_for(name), identity, allow_unowned=selected == name):
            continue
        act, done, errors = status_lines(name)
        delivery = delivery_for(name)
        owner = delivery.get('session') or delivery.get('thread') or delivery.get('adapter', 'none')
        print('set %s (%s %s, acked #%d):' % (name, delivery.get('mode'), str(owner)[:8], ack_cursor(name)[0]))
        state = delivery_status(name)
        if state:
            print('  ' + state)
        for s in act:
            print('  active  ' + s)
        for s in done:
            print('  ended   ' + s)
        for e in errors:
            print('  CONFIG  ' + e)


def resolve_set(args, identity):
    if '--set' in args:
        i = args.index('--set')
        if i + 1 >= len(args):
            raise ValueError('--set needs a name')
        name = args[i + 1]
        del args[i:i + 2]
        return validate_set(name)
    name = os.environ.get('AW_SET') or ('s-' + identity['id'][:8] if identity['id'] else None)
    return validate_set(name) if name else None


def _main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if not argv or argv[0] in ('-h', '--help'):
        print(__doc__)
        return 0
    argv = list(argv)
    if argv[0] == '--set' and len(argv) >= 3:
        argv = [argv[2], '--set', argv[1]] + argv[3:]
    cmd, args = argv[0], list(argv[1:])
    identity = current_identity()
    if cmd == 'daemon':
        Daemon().run()
        return 0
    if cmd == 'hook':
        hook_session = None
        try:
            hook_session = json.loads(sys.stdin.read() or '{}').get('session_id')
        except Exception:
            pass
        return waiter('hook', current_identity(hook_session))
    if cmd == 'wait':
        selected = resolve_set(args, identity) if '--set' in args or os.environ.get('AW_SET') else None
        return waiter('wait', identity, selected)
    if cmd == 'stream':
        cmd_stream(identity, parse_dur(args[0]) if args else 1740)
        return 0
    if cmd == 'check':
        cmd_check(identity, resolve_set(args, identity) if '--set' in args or os.environ.get('AW_SET') else None)
        return 0
    if cmd == 'status':
        selected = resolve_set(args, identity) if '--set' in args or os.environ.get('AW_SET') else None
        cmd_status(identity, '--all' in args, selected)
        return 0
    if cmd == 'ensure':
        health = ensure_health()
        if health['unhealthy']:
            for name in list_sets():
                deliver_push(name, health)
        print(health['text'])
        return int(health['unhealthy'])
    if cmd == 'rehost':
        print('data directory is now bound to %s' % rehost_data())
        return 0
    if cmd == 'doctor':
        return doctor()
    if cmd == 'log':
        name = resolve_set(args, identity)
        n = int(args[0]) if args else 20
        for e in load_events(name, 0)[-n:]:
            print(fmt_event(e))
        return 0
    if cmd == 'deliver':
        name = resolve_set(args, identity)
        if not name:
            raise ValueError('deliver needs --set NAME')
        if not os.path.isdir(set_dir(name)):
            raise ValueError('unknown set %s' % name)
        ensure_data_host()
        if '--resume-push' in args:
            args.remove('--resume-push')
            if args:
                raise ValueError('--resume-push cannot be combined with another adapter')
            with locked('set-' + name):
                if delivery_for(name).get('mode') != 'push':
                    raise ValueError('--resume-push requires a push delivery')
                state = delivery_state(name)
                state.update(paused=False, next_try=0)
                write_atomic(os.path.join(set_dir(name), 'delivery_state.json'), json.dumps(state) + '\n')
            return 0
        if not args:
            raise ValueError('deliver needs codex, command, claude, or none')
        kind = args.pop(0)
        if kind == 'codex' and args:
            delivery = {'mode': 'push', 'adapter': 'codex', 'thread': args.pop(0), 'host': socket.gethostname()}
            if args:
                raise ValueError('codex adapter accepts one thread id')
        elif kind == 'command':
            timeout = 60
            if len(args) >= 2 and args[0] == '--timeout':
                timeout = float(args[1])
                args = args[2:]
            if timeout <= 0:
                raise ValueError('command timeout must be positive')
            if args and args[0] == '--':
                args = args[1:]
            if not args:
                raise ValueError('command adapter needs argv')
            delivery = {'mode': 'push', 'adapter': 'command', 'argv': args,
                        'timeout': timeout, 'host': socket.gethostname()}
        elif kind == 'claude' and args:
            delivery = {'mode': 'pull', 'agent': 'claude', 'session': args.pop(0)}
            if args:
                raise ValueError('claude adapter accepts one session id')
        elif kind == 'none':
            if args:
                raise ValueError('none adapter accepts no arguments')
            delivery = {'mode': 'pull', 'agent': 'none'}
        else:
            raise ValueError('invalid delivery adapter arguments')
        with locked('set-' + name):
            write_delivery(name, delivery)
            if delivery.get('mode') == 'push':
                write_atomic(os.path.join(set_dir(name), 'delivery_state.json'), '{}\n')
        return 0
    if cmd in ('add', 'rm', 'adopt', 'path'):
        name = resolve_set(args, identity)
        if not name:
            print('aw: need --set NAME or a session id', file=sys.stderr)
            return 1
        d = set_dir(name)
        os.makedirs(d, exist_ok=True)
        if cmd == 'path':
            print(os.path.join(d, 'targets'))
            return 0
        tp = os.path.join(d, 'targets')
        with locked('set-' + name):
            if cmd in ('add', 'rm'):
                target_text, unsafe = targets_text(tp)
                if unsafe:
                    raise ValueError('unsafe targets chain; inspect contents, then chmod -R go-w %s (%s)' % (DATA, ', '.join(unsafe)))
            current = delivery_for(name)
            if cmd == 'adopt':
                if identity['agent'] == 'none' or not identity['id']:
                    print('aw: adopt requires an active session', file=sys.stderr)
                    return 1
                current = initial_delivery(identity)
                write_delivery(name, current)
            elif not read(os.path.join(d, 'delivery')) and not read(os.path.join(d, 'owner')).strip():
                current = initial_delivery(identity)
                write_delivery(name, current)
            if not delivery_belongs(current, identity, allow_unowned=True):
                print('aw: set %s belongs to another delivery; use "aw adopt --set %s"' % (name, name), file=sys.stderr)
                return 1
            if cmd == 'add':
                if not args:
                    print('aw: add needs a target, e.g. aw add slurm:12345 log=/path/progress.log', file=sys.stderr)
                    return 1
                line = ' '.join(shlex.quote(a) for a in args)
                tmp = tp + '.check'
                write_atomic(tmp, line + '\n')
                _, errors = parse_targets(tmp)
                os.unlink(tmp)
                if errors:
                    print('aw: ' + '; '.join(errors), file=sys.stderr)
                    return 1
                with open(tp, 'a') as f:
                    f.write(line + '\n')
            elif cmd == 'rm':
                keep = []
                for raw in target_text.splitlines():
                    try:
                        tok = shlex.split(strip_comment(raw))
                    except ValueError:
                        keep.append(raw)
                        continue
                    if tok and (tok[0] in args or any('name=' + a in tok for a in args)):
                        continue
                    keep.append(raw)
                write_atomic(tp, '\n'.join(keep) + ('\n' if keep else ''))
        started = ensure_daemon()
        print('set %s: %s%s' % (name, tp, ' (daemon started)' if started else ''))
        return 0
    if cmd == 'stop-daemon':
        a = read(os.path.join(DATA, 'daemon.pid')).split()
        if a and a[1] == socket.gethostname():
            try:
                os.kill(int(a[0]), signal.SIGTERM)
                print('sent TERM to %s' % a[0])
            except ProcessLookupError:
                print('not running')
        return 0
    print('aw: unknown command %s' % cmd, file=sys.stderr)
    return 1


def main(argv=None):
    os.umask(0o077)
    try:
        return _main(argv)
    except (OSError, ValueError, RuntimeError, IndexError, json.JSONDecodeError) as e:
        print('aw: %s' % e, file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
