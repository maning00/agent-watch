#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""aw (agent watch): a persistent, low-noise watcher for background work.

One daemon per host polls every target listed in $AW_DATA/sets/<set>/targets and appends
meaningful transitions to $AW_DATA/sets/<set>/events.log (JSON lines, seq-numbered).
Consumers deliver the events not yet acknowledged to the owning session:
  aw hook    Stop-hook entry (asyncRewake): blocks until events or heartbeat
  aw wait    the same for a background Bash command (exit 0 = deliver; re-arm needed)
  aw stream  Monitor mode: print events as they come, exit before the 30-min Monitor cap
  aw check   print pending events + status + whether a waiter is armed, never blocks
Target editing: aw add / aw rm, or edit the targets file directly (picked up next poll).
See docs/protocol.md for the event protocol.
"""
import configparser, fcntl, glob, hashlib, json, os, re, shlex, signal, shutil, socket, stat, subprocess, sys, threading, time
import traceback
from contextlib import ExitStack

STATE_HOME = os.path.expanduser(os.environ.get('XDG_STATE_HOME', '~/.local/state'))
DATA = os.environ.get('AW_DATA', os.path.join(STATE_HOME, 'aw'))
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
CONFIG = configparser.ConfigParser()
CONFIG.read(os.path.expanduser(os.environ.get('AW_CONFIG', '~/.config/aw/config.ini')))
SSH = shlex.split(os.environ.get('AW_SSH', CONFIG.get('ssh', 'args', fallback=
                  'ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=10 -o ServerAliveCountMax=2')))
HOSTS = dict(CONFIG.items('hosts')) if CONFIG.has_section('hosts') else {}
HOSTS.update({k[8:]: v for k, v in os.environ.items() if k.startswith('AW_HOST_')})
CODEX_BIN = os.environ.get('AW_CODEX_BIN', CONFIG.get('codex', 'bin', fallback='codex'))
DEFAULT_ERR = (r'Traceback \(most recent call last\)|Segmentation fault|core dumped|'
               r'Out of memory|OutOfMemoryError|\bKilled\b|Fatal Python error|'
               r'\bERROR\b|\bFATAL\b|\bFAILED\b')
CLASS = {'FAIL': 'urgent', 'LOST': 'urgent', 'REQUEUE': 'urgent', 'ERROR': 'urgent',
         'STALL': 'urgent', 'OVERDUE': 'urgent', 'UNREACH': 'urgent', 'SUSPEND': 'urgent',
         'CONFIG': 'urgent', 'START': 'start', 'END': 'normal', 'DONE': 'normal',
         'NOTE': 'normal', 'ADDED': 'info', 'REACH': 'info', 'RESUMED': 'info', 'STATE': 'info'}
OPTS = {'name', 'log', 'stall', 'max', 'err', 'err+', 'done', 'note', 'from', 'rc', 'host', 'preset'}
LOCAL_KINDS = {'slurm', 'docker', 'pid', 'file'}
PRESETS = {
    'gpu': r'NCCL|HSA|CUDA error|ECC|Memory access fault',
    'serving': r'EngineDeadError|Scheduler hit an exception',
}



PROBE_SRC = r'''
import glob as _g, json as _j, os as _o, re as _r, subprocess as _s, time as _t

def _run(cmd):
    p = _s.Popen(cmd, stdout=_s.PIPE, stderr=_s.PIPE, universal_newlines=True)
    try:
        out, err = p.communicate(timeout=40)
    except _s.TimeoutExpired:
        p.kill(); return 124, '', 'timeout'
    return p.returncode, out, err

def _slurm(job, scontrol, sacct):
    try:
        rc, out, err = _run([scontrol, 'show', 'job', '-o', str(job)])
    except Exception as e:
        return {'src': 'error', 'err': str(e)[:120]}
    line = next((l for l in out.splitlines() if l.startswith('JobId=')), '')
    if line:
        d = dict(_r.findall(r'(\w+)=(\S*)', line)); d['src'] = 'scontrol'; return d
    if 'Invalid job id' not in err:
        return {'src': 'error', 'err': (err or out).strip()[:120]}
    try:
        rc, out, err = _run([sacct, '-n', '-X', '-P', '-j', str(job), '-o', 'State,ExitCode,End,NodeList'])
        rows = [l.split('|') for l in out.splitlines() if l.strip()]
        if rows:
            r = rows[-1]
            return {'src': 'sacct', 'JobState': r[0].split()[0], 'ExitCode': r[1], 'EndTime': r[2],
                    'NodeList': r[3] if len(r) > 3 else ''}
    except Exception:
        pass
    return {'src': 'none'}

def _scan(path, off, rx, cap):
    with open(path, 'rb') as f:                   # open() revalidates NFS attributes
        st = _o.fstat(f.fileno())
    size = st.st_size
    if off > size:
        off = 0                                   # truncated or rotated
    res = {'size': size, 'mtime': st.st_mtime, 'off': off, 'n': 0, 'lines': [], 'skipped': 0}
    if size > off:
        start = max(off, size - cap); res['skipped'] = start - off
        with open(path, 'rb') as f:
            f.seek(start); data = f.read(size - start)
        nl = data.rfind(b'\n')
        if nl < 0 and len(data) < 65536:
            res['off'] = start; return res        # wait for the line to complete
        use = data if nl < 0 else data[:nl + 1]
        res['off'] = start + len(use)
        if rx is not None:
            for line in use.decode('utf-8', 'replace').splitlines():
                if rx.search(line):
                    res['n'] += 1
                    if len(res['lines']) < 20:
                        res['lines'].append(line.strip()[:300])
    return res

def probe(spec):
    out = {'now': _t.time(), 'slurm': {}, 'files': {}}
    for j in spec.get('slurm', []):
        out['slurm'][str(j)] = _slurm(j, spec.get('scontrol', 'scontrol'), spec.get('sacct', 'sacct'))
    for f in spec.get('files', []):
        rx = _r.compile(f['re']) if f.get('re') else None
        r = {}
        for g in f['globs']:
            paths = sorted(_g.glob(g)) if any(c in g for c in '*?[') else [g]
            for p in paths:
                try:
                    if not _o.path.isfile(p):
                        continue
                    off = f['offs'].get(p)
                    if off is None:
                        off = 0 if f.get('from', 'start') == 'start' else _o.stat(p).st_size
                    r[p] = _scan(p, off, rx, f.get('cap', 8 << 20))
                except Exception as e:
                    r[p] = {'error': str(e)[:120]}
        out['files'][f['key']] = r
    return out
'''
_probe_ns = {}
exec(PROBE_SRC, _probe_ns)


def probe_local(spec):
    return _probe_ns['probe'](spec)


def probe_remote(dest, spec):
    script = PROBE_SRC + '\nprint(_j.dumps(probe(%r)))\n' % (spec,)
    try:
        p = subprocess.run(SSH + [dest, 'python3', '-'], input=script, capture_output=True,
                           text=True, timeout=90)
        if p.returncode != 0:
            return None, 'ssh rc=%d %s' % (p.returncode, p.stderr.strip()[-160:])
        return json.loads(p.stdout.strip().splitlines()[-1]), None
    except Exception as e:
        return None, '%s: %s' % (type(e).__name__, str(e)[:160])


def probe_docker(name, logs_since, now):
    try:
        p = subprocess.run(['docker', 'inspect', '--type', 'container', name], capture_output=True,
                           text=True, timeout=30)
    except Exception as e:
        return {'error': str(e)[:120]}
    if p.returncode != 0:
        if 'No such' in p.stderr:
            return {'missing': True}
        return {'error': p.stderr.strip()[:120]}
    d = json.loads(p.stdout)[0]
    st = d['State']
    o = {'Status': st.get('Status'), 'ExitCode': st.get('ExitCode'), 'OOMKilled': st.get('OOMKilled'),
         'StartedAt': st.get('StartedAt'), 'RestartCount': d.get('RestartCount', 0)}
    if logs_since is not None:
        cmd = ['docker', 'logs', '--until', '%.3f' % now, name]
        if logs_since > 0:
            cmd[2:2] = ['--since', '%.3f' % logs_since]
        try:
            q = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60)
            o['logtext'] = q.stdout[-(8 << 20):].decode('utf-8', 'replace')
            o['logbytes'] = len(q.stdout)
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
        raise RuntimeError('data directory belongs to host %r; use aw rehost after stopping its daemon' % recorded)
    return recorded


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
    if sys.version_info < (3, 8):
        print('ERROR Python 3.8 or newer is required')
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


def delivery_for(name):
    path = os.path.join(set_dir(name), 'delivery')
    raw = read(path)
    if raw:
        return json.loads(raw)
    legacy = read(os.path.join(set_dir(name), 'owner')).strip()
    if legacy:
        return {'mode': 'pull', 'agent': 'claude', 'session': legacy}
    return {'mode': 'pull', 'agent': 'none'}


def write_delivery(name, delivery):
    write_atomic(os.path.join(set_dir(name), 'delivery'), json.dumps(delivery, sort_keys=True) + '\n')


def parse_targets(path):
    """Return (targets, errors). One target per line: <kind>:<id> [key=value ...]."""
    targets, errors, seen = [], [], set()
    for i, raw in enumerate(read(path).splitlines(), 1):
        line = re.sub(r'(^|\s)#.*$', '', raw).strip()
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
            alias = kind if kind in HOSTS else None
            if kind not in LOCAL_KINDS and alias is None:
                raise ValueError('unknown kind %r (slurm|docker|pid|file|%s)' % (kind, '|'.join(sorted(HOSTS))))
            if not ident:
                raise ValueError('missing id after %s:' % kind)
            if kind in ('pid',) and not ident.isdigit():
                raise ValueError('pid must be numeric')
            if (kind == 'slurm' or alias) and not re.fullmatch(r'\d+(_\d+)?', ident):
                raise ValueError('slurm job id must be numeric')
            host = alias or opts.get('host', 'local')
            if kind in ('docker', 'pid') and host != 'local':
                raise ValueError('host= is supported only for slurm and file targets')
            if host != 'local' and host not in HOSTS:
                raise ValueError('unknown host %r' % host)
            t = {'key': spec, 'kind': 'slurm' if alias else kind,
                 'id': ident, 'host': host, 'name': opts.get('name', spec), 'opts': opts,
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
            err = opts.get('err', DEFAULT_ERR)
            if 'preset' in opts:
                if opts['preset'] not in PRESETS:
                    raise ValueError('unknown error preset %r' % opts['preset'])
                err = '(?:%s)|(?:%s)' % (err, PRESETS[opts['preset']])
            if 'err+' in opts:
                err = '(?:%s)|(?:%s)' % (err, opts['err+'])
            t['re'] = {k: v for k, v in (('err', err), ('done', opts.get('done')), ('note', opts.get('note'))) if v}
            for v in t['re'].values():
                re.compile(v)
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


def update_logs(S, t, ts, files, now_t, vbytes=None, vtext=None):
    """Account log growth, scan matches. files: probe result {path: res}; returns new offsets."""
    grew, errs, dones, notes = False, [], [], []
    fs = ts.setdefault('files', {})
    rx = {k: re.compile(v) for k, v in t['re'].items()}
    for path, r in (files or {}).items():
        if 'error' in r:
            continue
        prev = fs.get(path)
        if prev is None or r['size'] != prev.get('size'):
            grew = grew or prev is not None or r['size'] > 0
        fs[path] = {'size': r['size'], 'off': r['off'], 'mtime': r['mtime']}
        for line in r['lines']:
            for k, lst in (('done', dones), ('note', notes), ('err', errs)):
                if k in rx and rx[k].search(line):
                    lst.append((path, line))
                    break
        extra = r['n'] - len(r['lines'])
        if extra > 0 and 'err' in rx:
            errs.extend([(path, None)] * extra)
    if vtext is not None:
        if vbytes:
            grew = True
            v = fs.setdefault('docker-logs', {'size': 0, 'off': 0, 'mtime': now_t})
            v['size'] += vbytes; v['off'] = v['size']; v['mtime'] = now_t
        for line in vtext.splitlines():
            for k, lst in (('done', dones), ('note', notes), ('err', errs)):
                if k in rx and rx[k].search(line):
                    lst.append(('docker-logs', line.strip()[:300]))
                    break
    if grew:
        ts['last_growth'] = now_t
        if ts.get('stalled'):
            ts['stalled'] = False
            S.emit('RESUMED', t, 'log growth resumed')
    if errs:
        ts['err_total'] = ts.get('err_total', 0) + len(errs)
        first = next(((p, l) for p, l in errs if l), (errs[0][0], '?'))
        if now_t >= ts.get('err_cool_until', 0):
            S.emit('ERROR', t, '%d new match(es) in %s: %s' % (len(errs), os.path.basename(first[0]), first[1]))
            ts['err_cool_until'] = now_t + ERRCOOL
        else:
            ts['err_sup'] = ts.get('err_sup', 0) + len(errs)
            ts['err_last'] = '%s: %s' % (os.path.basename(first[0]), first[1])
    if ts.get('err_sup') and now_t >= ts.get('err_cool_until', 0):
        S.emit('ERROR', t, '+%d more match(es) during cooldown, last %s' % (ts['err_sup'], ts.get('err_last')))
        ts['err_sup'] = 0
        ts['err_cool_until'] = now_t + ERRCOOL
    if dones and not ts.get('done'):
        ts['done'] = True
        S.emit('DONE', t, 'done marker: %s' % dones[-1][1])
    if notes:
        S.emit('NOTE', t, '%d line(s), last: %s' % (len(notes), notes[-1][1]))


def check_timers(S, t, ts, now_t):
    if ts.get('phase') != 'running':
        return
    if t['stall'] > 0 and not ts.get('stalled'):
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
        if restarted:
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


class Daemon:
    def __init__(self):
        self.stop = False
        self.workers = {}
        self.workers_lock = threading.Lock()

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
        write_atomic(os.path.join(DATA, 'daemon.pid'), '%d %s\n' % (os.getpid(), socket.gethostname()))
        signal.signal(signal.SIGTERM, lambda *a: setattr(self, 'stop', True))
        threading.Thread(target=self.push_scheduler, daemon=True).start()
        print('%s daemon start pid=%d poll=%ss data=%s' % (hm(), os.getpid(), POLL, DATA), flush=True)
        while not self.stop:
            t0 = now()
            try:
                self.poll()
            except Exception:
                print(traceback.format_exc(), flush=True)
            while not self.stop and now() - t0 < POLL:
                time.sleep(min(1, POLL))

    def push_scheduler(self):
        while not self.stop:
            for name in list_sets():
                try:
                    d = delivery_for(name)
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
            targets, errors = parse_targets(tp)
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
            ekey = hashlib.md5('|'.join(sorted(e.split(': ', 1)[-1] for e in errors)).encode()).hexdigest()
            if errors and S.st.get('cfg_reported') != ekey:
                S.emit('CONFIG', name, 'targets file errors: ' + '; '.join(errors))
            S.st['cfg_reported'] = ekey if errors else ''
            keys = {t['key'] for t in targets}
            for k in list(S.st['targets']):
                if k not in keys:
                    del S.st['targets'][k]
            live = [t for t in targets if not done_for_good(S.st['targets'].get(t['key'], {}))]
            sets.append((S, live))

        groups = {}
        for S, live in sets:
            for t in live:
                ts = S.st['targets'].setdefault(t['key'], {})
                g = groups.setdefault(t['host'], {'slurm': [], 'files': []})
                if t['kind'] == 'slurm' and t['id'] not in g['slurm'] and ts.get('phase') not in TERMINAL:
                    g['slurm'].append(t['id'])
                if t['logs']:
                    g['files'].append({'key': '%s|%s' % (S.name, t['key']), 'globs': t['logs'],
                                       'offs': {p: v['off'] for p, v in ts.get('files', {}).items()},
                                       'from': t['opts'].get('from', 'start'),
                                       're': '|'.join('(?:%s)' % v for v in t['re'].values())})
        results, errs = {}, {}

        def do(host, spec):
            if host == 'local':
                spec['scontrol'] = os.environ.get('AW_SCONTROL', 'scontrol')
                spec['sacct'] = os.environ.get('AW_SACCT', 'sacct')
                try:
                    results[host] = probe_local(spec)
                except Exception as e:
                    errs[host] = str(e)[:160]
            else:
                results[host], err = probe_remote(HOSTS[host], spec)
                if err:
                    errs[host] = err
        th = [threading.Thread(target=do, args=(h, s)) for h, s in groups.items()]
        for x in th:
            x.start()
        for x in th:
            x.join(120)
        now_t = now()

        for S, live in sets:
            try:
                self.eval_set(S, live, results, errs, now_t)
            except Exception:
                tb = traceback.format_exc()
                print(tb, flush=True)
                if now_t - S.st.get('int_err_at', 0) > 3600:
                    S.st['int_err_at'] = now_t
                    S.emit('CONFIG', S.name, 'internal error in daemon: %s' % tb.strip().splitlines()[-1][:200])
            S.flush()

    def host_status(self, S, label, ok, err, now_t, users):
        h = S.st['hosts'].setdefault(label, {})
        if ok:
            if h.get('reported'):
                S.emit('REACH', label, 'reachable again after %s' % dur(now_t - h['down_since']))
            S.st['hosts'][label] = {}
            return
        h.setdefault('down_since', now_t)
        h['err'] = err
        if not h.get('reported') and now_t - h['down_since'] >= UNREACH:
            h['reported'] = True
            S.emit('UNREACH', label, 'unreachable for %s (%d target(s) frozen): %s'
                   % (dur(now_t - h['down_since']), len(users), err))

    def eval_set(self, S, live, results, errs, now_t):
        byhost = {}
        for t in live:
            byhost.setdefault(t['host'], []).append(t)
        for label, ts_ in byhost.items():
            if label != 'local' or any(t['kind'] == 'slurm' for t in ts_):
                ok = label not in errs
                if label == 'local':
                    r = results.get('local', {}).get('slurm', {})
                    bad = [v.get('err') for v in r.values() if v.get('src') == 'error']
                    self.host_status(S, 'slurm', not bad and ok, (bad or [errs.get('local')])[0], now_t,
                                     [t for t in ts_ if t['kind'] == 'slurm'])
                else:
                    self.host_status(S, label, ok, errs.get(label), now_t, ts_)
        for t in live:
            ts = S.st['targets'].setdefault(t['key'], {})
            res = results.get(t['host'])
            if t['host'] != 'local' and res is None:
                continue
            files = (res or {}).get('files', {}).get('%s|%s' % (S.name, t['key'])) if t['logs'] else None
            k = t['kind']
            if ts.get('phase') in TERMINAL:
                update_logs(S, t, ts, files, now_t)
                continue
            if k == 'slurm':
                o = (res or {}).get('slurm', {}).get(t['id'])
                if o is None or o.get('src') == 'error':
                    continue
                update_logs(S, t, ts, files, now_t)
                eval_slurm(S, t, ts, o, now_t)
            elif k == 'docker':
                since = None
                if t['dlog']:
                    since = ts.get('dlog_t')
                    if since is None:
                        since = 0 if t['opts'].get('from', 'start') == 'start' else now_t
                o = probe_docker(t['id'], since, now_t)
                if 'error' in o:
                    self.host_status(S, 'docker', False, o['error'], now_t, [t])
                    continue
                if t['dlog'] and 'logtext' in o:
                    ts['dlog_t'] = now_t
                update_logs(S, t, ts, files, now_t, o.get('logbytes'), o.get('logtext'))
                if o.get('missing'):
                    if ts.get('seen'):
                        eval_simple(S, t, ts, 'gone', 'removed', now_t, 'LOST', 'container removed (exit code unknown)')
                    else:
                        eval_simple(S, t, ts, 'pending', 'not created yet', now_t)
                    continue
                ts['seen'] = True
                s = o['Status']
                ph = {'created': 'pending', 'running': 'running', 'restarting': 'running', 'paused': 'suspended',
                      'exited': 'ended', 'dead': 'ended', 'removing': 'ended'}.get(s, 'running')
                restarted = 'phase' in ts and (o['RestartCount'] > ts.get('restarts', 0) or
                                               (ts.get('started') and o['StartedAt'] != ts['started'] and ph == 'running'))
                bad = o['ExitCode'] != 0 or o['OOMKilled']
                msg = 'exited code=%s oom=%s' % (o['ExitCode'], o['OOMKilled'])
                eval_simple(S, t, ts, ph, s, now_t, 'FAIL' if bad else 'END', msg, restarted)
                ts.update(restarts=o['RestartCount'], started=o['StartedAt'])
            elif k == 'pid':
                o = probe_pid(int(t['id']), ts.get('pstart'))
                update_logs(S, t, ts, files, now_t)
                if o['alive']:
                    ts['pstart'] = o['start']
                    eval_simple(S, t, ts, 'running', 'alive', now_t)
                else:
                    rcf = t['opts'].get('rc')
                    rc = read(rcf).strip() if rcf else ''
                    if rc:
                        typ, msg = ('END' if rc == '0' else 'FAIL'), 'exited rc=%s' % rc
                    elif 'done' in t['re']:
                        typ = 'END' if ts.get('done') else 'FAIL'
                        msg = 'exited after done marker' if ts.get('done') else 'exited WITHOUT done marker'
                    else:
                        typ, msg = 'END', 'exited (exit code unknown)'
                    eval_simple(S, t, ts, 'ended', 'exited', now_t, typ, msg)
            elif k == 'file':
                update_logs(S, t, ts, files, now_t)
                exists = bool(files) and t['logs'][0] in files
                if ts.get('done'):
                    ts.update(phase='ended', state='done')
                elif exists:
                    eval_simple(S, t, ts, 'running', 'growing', now_t)
                elif ts.get('phase') == 'running':
                    eval_simple(S, t, ts, 'gone', 'missing', now_t, 'LOST', 'file disappeared')
                else:
                    eval_simple(S, t, ts, 'pending', 'not created yet', now_t)
            check_timers(S, t, ts, now_t)
            ts['seen_at'] = now_t
            if ts.get('phase') in TERMINAL:
                ts.setdefault('ended_at', now_t)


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


def ensure_daemon():
    ensure_data_host()
    ok, why = daemon_alive()
    if ok:
        return False
    os.makedirs(DATA, exist_ok=True)
    log = open(os.path.join(DATA, 'daemon.log'), 'a')
    if log.tell() > 5 << 20:
        log.truncate(0)
    subprocess.Popen([sys.executable, os.path.realpath(__file__), 'daemon'], stdin=subprocess.DEVNULL,
                     stdout=log, stderr=log, start_new_session=True, close_fds=True, cwd='/')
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


def deliver_pull(sets, identity, mode, heartbeat=False, quiet_for=None, allow_unowned=False):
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
        batch = plan(events, now())
        if batch is None and not heartbeat:
            return None
        selected = batch if batch is not None else events
        text = digest(valid, selected, quiet_for if heartbeat and batch is None else None, mode)
        log_delivery(identity['id'], mode, text)
        for name in valid:
            ack_events(name, [e for e in selected if e['set'] == name])
        return text


def fmt_event(e, multi=False):
    seq = '#%d%s' % (e['seq'], '@' + e['set'] if multi and e.get('set') else '')
    return '%s %s %s %s: %s' % (seq, hm(e['ts']), e['type'], e['name'], e['msg'])


def status_lines(name):
    targets, errors = parse_targets(os.path.join(set_dir(name), 'targets'))
    full = json.loads(read(os.path.join(set_dir(name), 'state.json'), '{}') or '{}')
    st, hosts = full.get('targets', {}), full.get('hosts', {})
    t_now, act, done = now(), [], []
    for t in targets:
        ts = st.get(t['key'], {})
        ph = ts.get('phase', 'new')
        hl = t['host'] if t['host'] != 'local' else 'slurm' if t['kind'] == 'slurm' else 'docker' if t['kind'] == 'docker' else ''
        hs = hosts.get(hl, {})
        s = '%s %s' % (t['name'], ts.get('state', 'unprobed'))
        if hs.get('down_since'):
            s += ' (host unreachable %s)' % dur(t_now - hs['down_since'])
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


def digest(sets, evs, quiet_for=None, mode='hook'):
    out = []
    if evs:
        urg = sum(1 for e in evs if e['cls'] == 'urgent')
        if quiet_for is not None:
            out.append('[aw %sZ] QUIET: no wake-worthy event for %s (heartbeat); %d info event(s):'
                       % (hm(), dur(quiet_for), len(evs)))
        else:
            out.append('[aw %sZ] %d event(s)%s' % (hm(), len(evs), ', %d urgent' % urg if urg else ''))
        multi = len({e.get('set') for e in evs}) > 1
        for e in sorted(evs, key=lambda e: e['ts'])[:30]:
            out.append(fmt_event(e, multi))
        if len(evs) > 30:
            out.append('... +%d more (aw log)' % (len(evs) - 30))
    else:
        out.append('[aw %sZ] QUIET: no events for %s (heartbeat)' % (hm(), dur(quiet_for or 0)))
    for name in sets:
        act, done, _ = status_lines(name)
        if act or done:
            out.append('active[%s]: %s' % (name, ' | '.join(act[:8]) + (' | +%d more' % (len(act) - 8) if len(act) > 8 else '') if act else 'none'))
    ok, why = daemon_alive()
    if not ok:
        out.append('WARNING daemon not alive: %s' % why)
    if mode == 'wait':
        out.append('re-run: %s wait' % os.path.realpath(__file__))
    return '\n'.join(out)


def log_delivery(sid, mode, text):
    try:
        with open(os.path.join(DATA, 'deliveries.log'), 'a') as f:
            f.write('== %s %s session=%s\n%s\n' % (time.strftime('%F %T', time.gmtime()), mode, sid[:8], text))
    except OSError:
        pass


def render_batch(name, events, limit=4096):
    first, last = min(e['seq'] for e in events), max(e['seq'] for e in events)
    heading = '[aw] set %s #%d–#%d' % (name, first, last)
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
    return out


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


def deliver_push(name):
    with locked('set-' + name):
        delivery = delivery_for(name)
        if delivery.get('mode') != 'push' or delivery.get('host') != socket.gethostname():
            return
        state = delivery_state(name)
        if state.get('paused') or now() < state.get('next_try', 0):
            return
        events = [dict(e, set=name) for e in load_events(name, ack_cursor(name))]
        batch_events = plan(events, now())
        if not batch_events:
            return
        summary = render_batch(name, batch_events)
        batch = {'set': name, 'first': min(e['seq'] for e in batch_events),
                 'last': max(e['seq'] for e in batch_events), 'events': batch_events, 'text': summary}
        if delivery.get('adapter') == 'codex':
            outcome, reason = deliver_codex(delivery, batch)
        elif delivery.get('adapter') == 'command':
            outcome, reason = deliver_command(name, delivery, batch)
        else:
            outcome, reason = 'fatal', 'unknown adapter'
        if outcome == 'ok':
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
    os.makedirs(LEASES, exist_ok=True)
    key = lease_name(identity, selected)
    lease = os.path.join(LEASES, key)
    me = '%d %s %.0f %s' % (os.getpid(), socket.gethostname(), now(), mode)
    write_atomic(lease, me + '\n')
    cpid = find_claude_pid() if identity['agent'] == 'claude' and not allow_unowned else None
    t0, last_ensure = now(), 0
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
        if now() - last_ensure > 30:
            ensure_daemon()
            last_ensure = now()
        evs = []
        for s in sets:
            evs += [dict(e, set=s) for e in load_events(s, ack_cursor(s))]
        nact = sum(active_count(s) for s in sets)
        if nact == 0 and all(e['cls'] == 'info' for e in evs):
            if mode == 'wait':
                print('[aw] nothing active and no pending events; not re-arming is fine')
            return 0
        due = plan(evs, now()) is not None
        fire = due or (now() - t0 >= HB and nact > 0)
        if fire:
            text = deliver_pull(sets, identity, mode, not due, now() - t0, allow_unowned)
            if text is None:
                return 0
            if mode == 'hook':
                print(text, file=sys.stderr, flush=True)
                return 2
            print(text, flush=True)
            return 0
        time.sleep(3 if POLL >= 10 else 1)


def cmd_stream(identity, max_s):
    sets = owned_sets(identity)
    t0 = now()
    print('[aw %sZ] stream start, sets=%s' % (hm(), ','.join(sets) or 'none'), flush=True)
    while now() - t0 < max_s:
        ensure_daemon()
        for s in owned_sets(identity):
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
    sets = [selected] if selected else owned_sets(identity)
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
    print(digest(sets, evs, 0, 'check') if evs else '[aw %sZ] no pending events' % hm())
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
    ensure_daemon()


def cmd_status(identity, all_sets, selected=None):
    ok, why = daemon_alive()
    print('daemon: %s (%s)  data=%s' % ('alive' if ok else 'DOWN', why, DATA))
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
        print('started' if ensure_daemon() else 'already alive')
        return 0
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
                for raw in read(tp).splitlines():
                    tok = raw.split()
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
    try:
        return _main(argv)
    except (ValueError, RuntimeError, IndexError, json.JSONDecodeError) as e:
        print('aw: %s' % e, file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
