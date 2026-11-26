"""Offline regression tests for command probes, partial polls and daemon health."""
import contextlib
import fcntl
import io
import json
import os
import re
import socket
import stat
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

os.environ['AW_CONFIG'] = os.devnull
import aw


class Workspace(unittest.TestCase):
    def setUp(self):
        self.umask = os.umask(0o077)
        self.tmp = tempfile.TemporaryDirectory()
        self.patches = [mock.patch.object(aw, 'DATA', self.tmp.name),
                        mock.patch.object(aw, 'SETS', os.path.join(self.tmp.name, 'sets')),
                        mock.patch.object(aw, 'LEASES', os.path.join(self.tmp.name, 'leases')),
                        mock.patch.object(aw, 'ERR_EXTRA', '')]
        for patch in self.patches:
            patch.start()
        self.addCleanup(self.cleanup)
        self.directory = aw.set_dir('demo')
        os.makedirs(self.directory)
        self.path = os.path.join(self.directory, 'targets')
        self.daemon = aw.Daemon()
        self.identity = {'agent': 'claude', 'id': 'session-test'}

    def cleanup(self):
        for patch in reversed(self.patches):
            patch.stop()
        self.tmp.cleanup()
        os.umask(self.umask)

    def put(self, path, text):
        with open(path, 'w') as f:
            f.write(text)
        return path

    def targets(self, text):
        self.put(self.path, text)
        targets, errors = aw.parse_targets(self.path)
        self.assertFalse(errors, errors)
        return targets

    def state(self):
        return aw.SetState('demo')

    def events(self):
        return aw.load_events('demo', 0)

    def executable(self, name, body):
        path = os.path.join(self.tmp.name, name)
        self.put(path, '#!%s\n%s' % (sys.executable, textwrap.dedent(body)))
        os.chmod(path, 0o700)
        return path

    def evaluation(self, targets, results, errors=None, stamp=1000):
        S = self.state()
        pids = {aw.state_task('demo', t): aw.probe_pid(int(t['id']),
                    S.st['targets'].get(t['key'], {}).get('pstart')) for t in targets if t['kind'] == 'pid'}
        self.daemon.eval_set(S, targets, results, errors or {}, stamp, pids)
        S.flush()
        return S

    def stale_health(self, poll=100, start=90, interval=60):
        self.put(os.path.join(aw.DATA, 'daemon.poll'), '123 %s\n' % poll)
        self.put(os.path.join(aw.DATA, 'daemon.start'), '%s\n' % start)
        self.put(os.path.join(aw.DATA, 'daemon.pid'), '123 %s %s\n' % (socket.gethostname(), interval))

    def pull(self, name='demo'):
        aw.write_delivery(name, {'mode': 'pull', 'agent': 'claude', 'session': self.identity['id']})
        os.makedirs(aw.LEASES, exist_ok=True)
        self.put(os.path.join(aw.LEASES, 'lease-test'), 'mine\n')
        return ('lease-test', 'mine')


class CommandTest(Workspace):
    def test_parse_contract_and_quoted_comments(self):
        t = self.targets("cmd:job run='printf \"running # detail\"' # comment\nfile:/tmp/run#1.log\n")
        self.assertIn(' # detail', t[0]['opts']['run'])
        self.assertEqual(t[1]['id'], '/tmp/run#1.log')
        for line in ('cmd:j', 'cmd:j run=true host=local', 'cmd:j run=true timeout=101s',
                     'cmd:j run=true timeout=0', 'pid:2 run=true', 'file:/tmp/x timeout=2'):
            with self.subTest(line=line):
                self.put(self.path, line)
                self.assertTrue(aw.parse_targets(self.path)[1])

    def test_all_states_first_terminal_and_requeue(self):
        for word, phase, event in [('pending', 'pending', 'ADDED'), ('running', 'running', 'ADDED'),
                                   ('suspended', 'suspended', 'ADDED'), ('done', 'ended', 'END'),
                                   ('failed', 'ended', 'FAIL'), ('gone', 'gone', 'LOST')]:
            t = self.targets('cmd:%s run=true' % word)[0]
            S = self.evaluation([t], {('target', 'demo', t['key']): {'word': word, 'detail': 'detail'}})
            self.assertEqual(S.st['targets'][t['key']]['phase'], phase)
            self.assertEqual(S.st['targets'][t['key']]['state'], word + ': detail')
            self.assertEqual(self.events()[-1]['type'], event)
            if phase in aw.TERMINAL:
                self.assertIn('already finished', self.events()[-1]['msg'])
        t = self.targets('cmd:running run=true')[0]
        self.evaluation([t], {('target', 'demo', t['key']): {'word': 'pending', 'detail': ''}})
        self.assertEqual(self.events()[-1]['type'], 'REQUEUE')
        self.evaluation([t], {('target', 'demo', t['key']): {'word': 'suspended', 'detail': ''}})
        self.assertEqual(self.events()[-1]['type'], 'SUSPEND')

    def test_command_environment_output_and_working_directory(self):
        t = self.targets("cmd:job run='printf \"\\nRUNNING\\t%s %s %s\" \"$AW_SET\" \"$AW_TARGET\" \"$PWD\"'")[0]
        result = aw.probe_cmd('demo', t)
        self.assertEqual(result['word'], 'running')
        self.assertEqual(result['detail'], 'demo job ' + self.directory)

    def test_failures_freeze_then_unreach_and_reach(self):
        t = self.targets('cmd:job run=true')[0]
        self.evaluation([t], {('target', 'demo', t['key']): {'word': 'running', 'detail': ''}})
        with mock.patch.object(aw, 'UNREACH', 0):
            S = self.evaluation([t], {}, {('target', 'demo', t['key']): 'timeout'}, 1100)
        self.assertEqual(S.st['targets'][t['key']]['phase'], 'running')
        self.assertEqual(self.events()[-1]['type'], 'UNREACH')
        self.assertEqual(self.events()[-1]['name'], 'cmd:job')
        self.evaluation([t], {('target', 'demo', t['key']): {'word': 'done', 'detail': ''}}, stamp=1200)
        self.assertIn('REACH', [e['type'] for e in self.events()])
        for command in ('exit 2', 'printf unknown', 'sleep 5'):
            t['opts']['run'], t['timeout'] = command, 0.08
            self.assertIn('error', aw.probe_cmd('demo', t))

    def test_bounded_stdout_and_stderr(self):
        code = "import os; os.write(1,b'running '+b'x'*2000000); os.write(2,b'y'*2000000+b'TAIL')"
        rc, out, err = aw.run_bounded([sys.executable, '-c', code], 3)
        self.assertEqual(rc, 0)
        self.assertEqual(len(out), 65536)
        self.assertEqual(len(err), 1024)
        self.assertTrue(err.endswith('TAIL'))

    def test_timeout_kills_descendants(self):
        record = os.path.join(self.tmp.name, 'child')
        script = self.executable('descendant', '''
            import os, subprocess, sys, time
            child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(20)'])
            with open(sys.argv[1], 'w') as f: f.write(str(child.pid))
            time.sleep(20)
        ''')
        with self.assertRaises(subprocess.TimeoutExpired):
            aw.run_bounded([script, record], 0.25)
        child = int(aw.read(record))
        for _ in range(50):
            if not aw.process_alive(child):
                break
            time.sleep(0.005)
        self.assertFalse(aw.process_alive(child))

    def test_terminal_command_never_runs_again_even_during_tail(self):
        self.targets('cmd:job run=true log=/tmp/missing-cmd-log')
        with mock.patch.object(aw, 'probe_cmd', return_value={'word': 'done', 'detail': ''}) as command:
            self.daemon.poll()
            self.daemon.poll()
            with mock.patch.object(aw, 'GRACE', 0):
                self.daemon.poll()
        command.assert_called_once()

    def test_tasks_are_keyed_by_set_and_target(self):
        self.targets('cmd:same run=true\ndocker:same\n')
        os.makedirs(aw.set_dir('other'))
        self.put(os.path.join(aw.set_dir('other'), 'targets'), 'cmd:same run=false\ndocker:same\n')
        seen = []
        def phase(tasks):
            seen.extend(tasks)
            return {}, {key: 'offline' for key in tasks}
        with mock.patch.object(self.daemon, 'probe_phase', side_effect=phase):
            self.daemon.poll()
        self.assertEqual(set(seen), {('target', 'demo', 'cmd:same'), ('target', 'other', 'cmd:same'),
                                     ('target', 'demo', 'docker:same'), ('target', 'other', 'docker:same')})


class SecurityAndRulesTest(Workspace):
    def test_unsafe_chain_rejects_commands_but_keeps_other_targets(self):
        self.targets('cmd:job run=true\npid:7\n')
        for path in (aw.DATA, aw.SETS, self.directory, self.path):
            old = stat.S_IMODE(os.stat(path).st_mode)
            os.chmod(path, old | 0o020)
            t, errors = aw.parse_targets(self.path)
            self.assertEqual([x['kind'] for x in t], ['pid'])
            self.assertIn('chmod', errors[0])
            os.chmod(path, old)
        real = aw.os.fstat
        def wrong_owner(fd):
            st = real(fd)
            return SimpleNamespace(st_mode=st.st_mode, st_uid=st.st_uid + 1)
        with mock.patch.object(aw.os, 'fstat', side_effect=wrong_owner):
            t, errors = aw.parse_targets(self.path)
        self.assertEqual([x['kind'] for x in t], ['pid'])
        self.assertTrue(errors)

    def test_symlink_and_descriptor_replacement_do_not_trust_new_commands(self):
        text = 'cmd:old run=true\npid:7\n'
        self.put(self.path, text)
        original = self.path + '.original'
        os.rename(self.path, original)
        os.symlink(original, self.path)
        targets, errors = aw.parse_targets(self.path)
        self.assertEqual([x['kind'] for x in targets], ['pid'])
        self.assertTrue(errors)
        os.unlink(self.path)
        os.rename(original, self.path)
        real = aw.os.fstat
        def replace_after_open(fd):
            st = real(fd)
            self.put(original, 'cmd:injected run=false\n')
            os.replace(original, self.path)
            return st
        with mock.patch.object(aw.os, 'fstat', side_effect=replace_after_open):
            targets, errors = aw.parse_targets(self.path)
        self.assertFalse(errors)
        self.assertEqual(targets[0]['id'], 'old')

    def test_add_and_rm_refuse_unsafe_chain_without_rewriting(self):
        content = 'cmd:job run=true\npid:7\n'
        self.targets(content)
        for path in (aw.DATA, aw.SETS, self.directory, self.path):
            old = stat.S_IMODE(os.stat(path).st_mode)
            os.chmod(path, old | 0o020)
            for command in ('add', 'rm'):
                with mock.patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError, 'unsafe targets'):
                    aw._main([command, '--set', 'demo', 'pid:7'])
                self.assertEqual(aw.read(self.path), content)
            os.chmod(path, old)

    def test_entry_umask_creates_private_files_and_directories(self):
        os.umask(0o002)
        with mock.patch.object(aw, 'ensure_daemon', return_value=False), \
                mock.patch.dict(os.environ, {}, clear=True), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(aw.main(['add', '--set', 'private', 'pid:7']), 0)
        directory = aw.set_dir('private')
        self.assertEqual(stat.S_IMODE(os.stat(directory).st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(os.stat(os.path.join(directory, 'targets')).st_mode), 0o600)

    def test_extra_override_presets_and_explicit_err(self):
        with mock.patch.object(aw, 'ERR_EXTRA', 'custom%failure'):
            t = self.targets('pid:1 preset=gpu,serving err+=addon\npid:2 err=ONLY\n')
        rx = t[0]['re']['err']
        for text in ('custom%failure', 'out of memory', 'ECC', 'EngineDeadError', 'addon'):
            self.assertRegex(text, rx)
        self.assertIsNone(re.search(t[1]['re']['err'], 'custom%failure ERROR'))
        self.put(self.path, 'pid:1 preset=unknown')
        self.assertTrue(aw.parse_targets(self.path)[1])
        config = os.path.join(self.tmp.name, 'config.ini')
        self.put(config, '[errors]\nextra = file%error\n')
        env = dict(os.environ, AW_CONFIG=config, AW_ERR_EXTRA='env%error')
        p = subprocess.run([sys.executable, '-c', 'import aw; print(aw.ERR_EXTRA)'], env=env,
                           capture_output=True, text=True, timeout=3)
        self.assertEqual(p.stdout.strip(), 'env%error')
        env.pop('AW_ERR_EXTRA')
        p = subprocess.run([sys.executable, '-c', 'import aw; print(aw.ERR_EXTRA)'], env=env,
                           capture_output=True, text=True, timeout=3)
        self.assertEqual(p.stdout.strip(), 'file%error')

    def test_bad_extra_falls_back_with_one_config_per_set(self):
        for extra in ('[', '(?i)custom'):
            with mock.patch.object(aw, 'ERR_EXTRA', extra):
                t = self.targets('pid:987654321')[0]
                self.assertRegex('ERROR', t['re']['err'])
                self.daemon.poll()
                self.daemon.poll()
        configs = [e for e in self.events() if e['type'] == 'CONFIG']
        self.assertEqual(len(configs), 1)
        with mock.patch.object(aw, 'ERR_EXTRA', '(?i)custom'), mock.patch.object(aw.shutil, 'which', return_value=None), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            aw.doctor()
        self.assertIn('extra ignored', output.getvalue())

    def test_combined_target_regex_validation(self):
        self.put(self.path, "pid:1 done='(?i)done'")
        self.assertTrue(aw.parse_targets(self.path)[1])


class PartialProbeTest(Workspace):
    def scan(self, path, rules=None):
        return aw.probe_local({'files': [{'key': 'demo|file:' + path, 'globs': [path],
            'offs': {}, 're': rules or {'err': 'ERROR', 'note': 'NOTE', 'done': 'DONE'}}]})

    def test_many_notes_do_not_hide_done_or_invent_errors(self):
        log = self.put(os.path.join(self.tmp.name, 'log'), 'NOTE item\n' * 35 + 'DONE NOTE ERROR\n')
        t = self.targets('file:%s done=DONE note=NOTE' % log)
        results = self.scan(log)
        r = results['files']['demo|file:' + log][log]
        self.assertEqual(r['counts'], {'err': 0, 'note': 35, 'done': 1})
        self.assertLess(len(json.dumps(r)), 600)
        self.evaluation(t, {('local', 'logs'): results})
        types = [e['type'] for e in self.events()]
        self.assertIn('DONE', types)
        self.assertNotIn('ERROR', types)

    def test_glob_directory_and_file_stat_errors_are_read_failures(self):
        log = self.put(os.path.join(self.tmp.name, 'log'), 'ordinary\n')
        for function, pattern in (('listdir', self.tmp.name + '/*.log'), ('stat', log)):
            spec = {'files': [{'key': 'k', 'globs': [pattern], 'offs': {}, 're': {'err': 'ERROR'}}]}
            with mock.patch.object(aw._probe_ns['_o'], function, side_effect=PermissionError('denied')):
                result = aw.probe_local(spec)
            self.assertIn('error', result['files']['k'][pattern])
        result = aw.probe_local({'files': [{'key': 'k', 'globs': [self.tmp.name + '/missing/*.log'],
                                           'offs': {}, 're': {}}]})
        self.assertEqual(result['files']['k'], {})

    def test_path_error_freezes_file_without_lost_stall_or_fail(self):
        log = self.put(os.path.join(self.tmp.name, 'log'), 'running\n')
        t = self.targets('file:%s stall=1 done=DONE' % log)
        self.evaluation(t, {('local', 'logs'): self.scan(log)}, stamp=10)
        result = {'files': {'demo|' + t[0]['key']: {log: {'error': 'denied'}}}}
        S = self.evaluation(t, {('local', 'logs'): result}, {('local', 'logs'): 'denied'}, stamp=1000)
        self.assertEqual(S.st['targets'][t[0]['key']]['phase'], 'running')
        self.assertFalse(any(e['type'] in ('STALL', 'FAIL', 'LOST') for e in self.events()))

    def test_pid_done_and_rc_defer_on_failed_sources(self):
        t = self.targets('pid:7 log=/tmp/missing-test-log done=DONE rc=/tmp/test-exit-code stall=1')
        S = self.state()
        S.st['targets']['pid:7'] = {'phase': 'running', 'last_growth': 1, 'run_since': 1}
        S.flush()
        with mock.patch.object(aw, 'probe_pid', return_value={'alive': False, 'start': None}):
            self.evaluation(t, {}, {('local', 'logs'): 'timeout'})
            result = {'files': {'demo|pid:7': {}}, 'rc': {'demo|pid:7': {'value': '0'}}}
            self.evaluation(t, {('local', 'logs'): result})
        self.assertEqual([e['type'] for e in self.events()], ['END'])

    def test_rc_file_is_in_local_task_and_never_read_during_evaluation(self):
        t = self.targets('pid:7 rc=/tmp/test-exit-code')
        captured = {}
        def phase(tasks):
            captured.update(tasks)
            return {('local', 'logs'): {'rc': {'demo|pid:7': {'value': '8'}}}}, {}
        with mock.patch.object(self.daemon, 'probe_phase', side_effect=phase), \
                mock.patch.object(aw, 'probe_pid', return_value={'alive': False, 'start': None}):
            self.daemon.poll()
        self.assertEqual(captured[('local', 'logs')][1][0]['rc'], {'demo|pid:7': '/tmp/test-exit-code'})
        self.assertEqual(self.events()[-1]['type'], 'FAIL')

    def test_docker_partial_state_and_independent_failure_labels(self):
        t = self.targets('docker:first log=docker stall=1\ndocker:second log=docker stall=1')
        good = {'Status': 'running', 'ExitCode': 0, 'OOMKilled': False,
                'StartedAt': 'start', 'RestartCount': 0, 'logerr': 'logs denied'}
        results = {('target', 'demo', 'docker:first'): good, ('target', 'demo', 'docker:second'): {'error': 'inspect denied'}}
        with mock.patch.object(aw, 'UNREACH', 0):
            S = self.evaluation(t, results, {('target', 'demo', 'docker:first'): 'logs denied',
                                           ('target', 'demo', 'docker:second'): 'inspect denied'}, stamp=1)
            self.evaluation(t, results, {('target', 'demo', 'docker:first'): 'logs denied',
                                        ('target', 'demo', 'docker:second'): 'inspect denied'}, stamp=1000)
        self.assertEqual(S.st['targets']['docker:first']['phase'], 'running')
        self.assertNotIn('phase', S.st['targets']['docker:second'])
        health = {e['name']: e['msg'] for e in self.events() if e['type'] == 'UNREACH'}
        self.assertIn('probe failing for', health['docker:first'])
        self.assertIn('(1 target(s) frozen)', health['docker:second'])
        self.assertNotIn('STALL', [e['type'] for e in self.events()])
        good.update(logs=dict(aw._probe_ns['_matches'](), size=0, off=0, mtime=1000), until=12.345)
        good.pop('logerr')
        S = self.evaluation(t, results, {('target', 'demo', 'docker:second'): 'inspect denied'})
        self.assertEqual(S.st['targets']['docker:first']['dlog_t'], 12.345)
        self.assertEqual(S.st['hosts']['docker:first'], {})
        self.assertTrue(S.st['hosts']['docker:second'])
        self.assertIn('probe failing', ' '.join(aw.status_lines('demo')[0]))

    def test_streamed_docker_logs_have_counts_and_request_cursor(self):
        docker = self.executable('docker', '''
            import json, sys
            if sys.argv[1] == 'inspect':
                print(json.dumps([{'State': {'Status': 'running'}, 'RestartCount': 0}]))
            else:
                for _ in range(20000): print('NOTE progress')
                print('DONE ERROR NOTE')
        ''')
        with mock.patch.dict(os.environ, {'PATH': self.tmp.name + os.pathsep + os.environ.get('PATH', '')}):
            result = aw.probe_docker('box', 1, 23.4567, {'note': 'NOTE', 'done': 'DONE', 'err': 'ERROR'})
        self.assertEqual(result['until'], 23.457)
        self.assertEqual(result['logs']['counts'], {'note': 20000, 'done': 1, 'err': 0})
        self.assertLess(len(json.dumps(result)), 1000)
        self.assertNotIn('logtext', result)

    def test_shared_deadline_late_results_and_one_instance_then_recovery(self):
        log = self.put(os.path.join(self.tmp.name, 'log'), 'initial\n')
        self.targets('file:%s stall=1\npid:7 log=%s stall=1\ndocker:box log=%s stall=1' % (log, log, log))
        docker = {'Status': 'running', 'ExitCode': 0, 'OOMKilled': False, 'StartedAt': 'a', 'RestartCount': 0}
        with mock.patch.object(aw, 'probe_pid', return_value={'alive': True, 'start': 'a'}), \
                mock.patch.object(aw, 'probe_docker', return_value=docker):
            self.daemon.poll()
        entered, release = threading.Event(), threading.Event()
        real = aw.probe_local
        calls = []
        def blocked(spec):
            calls.append(1)
            entered.set()
            release.wait(2)
            return real(spec)
        try:
            with mock.patch.object(aw, 'probe_local', side_effect=blocked), \
                    mock.patch.object(aw, 'PROBE_TIMEOUT', 0.03), mock.patch.object(aw, 'UNREACH', 0), \
                    mock.patch.object(aw, 'probe_pid', return_value={'alive': False, 'start': 'a'}), \
                    mock.patch.object(aw, 'probe_docker', return_value=dict(docker, Status='paused')):
                self.daemon.poll()
                self.daemon.poll()
            self.assertTrue(entered.is_set())
            self.assertEqual(len(calls), 1)
            S = self.state()
            self.assertEqual(S.st['targets']['file:' + log]['phase'], 'running')
            self.assertEqual(S.st['targets']['pid:7']['phase'], 'ended')
            self.assertEqual(S.st['targets']['docker:box']['phase'], 'suspended')
            self.assertFalse(any(e['type'] in ('LOST', 'STALL') for e in self.events()))
            self.assertIn('UNREACH', [e['type'] for e in self.events()])
            release.set()
            self.daemon.probes[('local', 'logs')].join(1)
            # A late result did not mutate the persisted state or the previous poll's snapshot.
            self.assertTrue(self.state().st['hosts']['local'])
            with mock.patch.object(aw, 'probe_docker', return_value=docker):
                self.daemon.poll()
            self.assertIn('REACH', [e['type'] for e in self.events()])
        finally:
            release.set()

    def test_deadline_is_shared_across_all_tasks(self):
        release = threading.Event()
        daemon = aw.Daemon()
        try:
            with mock.patch.object(aw, 'PROBE_TIMEOUT', 0.04):
                begin = time.monotonic()
                results, errors = daemon.probe_phase({x: (lambda: release.wait(1), ()) for x in range(5)})
            self.assertLess(time.monotonic() - begin, 0.15)
            self.assertFalse(results)
            self.assertEqual(len(errors), 5)
        finally:
            release.set()
            for worker in daemon.probes.values():
                worker.join(1)

    def test_slurm_failure_does_not_block_local_logs_and_partial_jobs_advance(self):
        log = self.put(os.path.join(self.tmp.name, 'log'), 'DONE\n')
        t = self.targets('slurm:1 log=%s done=DONE\nslurm:2\nfile:%s done=DONE' % (log, log))
        S = self.state()
        S.st['targets']['slurm:2'] = {'phase': 'pending'}
        S.flush()
        files = {'files': {'demo|file:' + log: self.scan(log)['files']['demo|file:' + log],
                           'demo|slurm:1': self.scan(log)['files']['demo|file:' + log]}}
        S = self.evaluation(t, {('local', 'logs'): files, ('local', 'slurm'): {'slurm': {'1': {'src': 'error', 'err': 'down'}}}},
                            {('local', 'slurm'): 'down'})
        self.assertTrue(S.st['targets']['slurm:1']['done'])
        self.assertEqual(S.st['targets']['slurm:2']['phase'], 'pending')
        S = self.evaluation(t, {('local', 'logs'): files, ('local', 'slurm'): {'slurm': {'1': {'src': 'scontrol', 'JobState': 'RUNNING'}}}})
        self.assertEqual(S.st['targets']['slurm:1']['phase'], 'running')
        self.assertEqual(S.st['targets']['slurm:2']['phase'], 'pending')

    def test_slurm_failed_attempt_rotates_and_call_timeout_uses_remaining_budget(self):
        clock = SimpleNamespace(time=lambda: 10, monotonic=lambda: spent[0])
        spent, calls = [0], []
        def slurm(job, *args):
            calls.append(job)
            spent[0] += 2
            return {'src': 'error', 'err': 'controller down'}
        spec = {'slurm': ['1', '2'], 'budget': 2}
        with mock.patch.dict(aw._probe_ns, {'_t': clock, '_slurm': slurm}):
            first = aw.probe_local(spec)
            spent[0] = 0
            second = aw.probe_local(dict(spec, attempts=first['attempted']))
        self.assertEqual(calls, ['1', '2'])
        self.assertEqual(list(second['slurm']), ['2'])
        p = SimpleNamespace(returncode=0, stdout='', stderr='')
        with mock.patch.dict(aw._probe_ns, {'_t': clock}), mock.patch.object(aw.subprocess, 'run', return_value=p) as run:
            aw._probe_ns['_run'](['fake'], 5)
        self.assertEqual(run.call_args.kwargs['timeout'], 3)

    def test_sacct_failure_is_error_and_proc_absence_never_spawns_ps(self):
        invalid = SimpleNamespace(returncode=1, stdout='', stderr='Invalid job id')
        failed = SimpleNamespace(returncode=1, stdout='', stderr='accounting down')
        with mock.patch.object(aw.subprocess, 'run', side_effect=[invalid, failed]):
            result = aw.probe_local({'slurm': ['1']})
        self.assertEqual(result['slurm']['1']['src'], 'error')
        if os.path.isdir('/proc'):
            with mock.patch.object(aw.subprocess, 'run') as run:
                self.assertIsNone(aw.process_start(987654321))
                self.assertFalse(aw.process_alive(987654321))
                run.assert_not_called()

    def test_oversized_records_are_skipped_and_scanning_continues(self):
        scanner = aw._probe_ns['_Scanner'](aw._probe_ns['_rules']({'err': 'ERROR'}))
        for _ in range(20):
            scanner.feed(b'ERROR' + b'x' * 10000)
        scanner.feed(b'\r\nERROR real\n')
        self.assertNotIn('error', scanner.finish())
        self.assertEqual(scanner.result['counts']['err'], 1)
        self.assertEqual(scanner.result['examples']['err'], 'ERROR real')
        self.assertLessEqual(len(scanner.pending), 65536)
        path = self.put(os.path.join(self.tmp.name, 'long-line'), 'ERROR' + 'x' * 70000 + '\nERROR real\n')
        result = self.scan(path)['files']['demo|file:' + path][path]
        self.assertNotIn('error', result)
        self.assertEqual(result['counts']['err'], 1)

    def test_remote_budget_returns_partial_jobs_and_marks_unread_sources(self):
        path = self.put(os.path.join(self.tmp.name, 'log'), 'text\n')
        files = [{'key': key, 'globs': [path], 'offs': {}, 're': {'err': 'ERROR'}} for key in ('one', 'two')]
        with mock.patch.object(aw.signal, 'signal'), mock.patch.object(aw.signal, 'setitimer'), \
                mock.patch.dict(aw._probe_ns, {'_slurm': lambda *a: {'src': 'scontrol', 'JobState': 'RUNNING'},
                    '_scan': mock.Mock(side_effect=aw._probe_ns['_Budget']())}):
            result = aw.probe_local({'remote': True, 'slurm': ['1'], 'files': files})
        self.assertEqual(result['slurm']['1']['JobState'], 'RUNNING')
        self.assertIn('error', result['files']['one'][path])
        self.assertIn('error', result['files']['two'][path])

    def test_one_remote_task_combines_sets_and_local_slurm_is_separate(self):
        with mock.patch.dict(aw.HOSTS, {'remote': 'user@login.example.org'}):
            self.targets('slurm:1\nslurm:2 host=remote log=/tmp/a\nfile:/tmp/b host=remote\npid:7 log=/tmp/c')
            os.makedirs(aw.set_dir('other'))
            self.put(os.path.join(aw.set_dir('other'), 'targets'), 'slurm:3 host=remote\n')
            seen = {}
            def phase(tasks):
                seen.update(tasks)
                return {}, {key: 'offline' for key in tasks}
            with mock.patch.object(self.daemon, 'probe_phase', side_effect=phase):
                self.daemon.poll()
        self.assertEqual(set(seen), {('local', 'slurm'), ('local', 'logs'), ('host', 'remote')})
        spec = seen[('host', 'remote')][1][1]
        self.assertEqual(spec['slurm'], ['2', '3'])
        self.assertEqual(len(spec['files']), 2)



class HealthTest(Workspace):
    def test_stuck_and_down_show_progress_and_action(self):
        self.stale_health()
        with mock.patch.object(aw, 'now', return_value=1100):
            self.assertIn('DOWN', aw.daemon_health()['text'])
            with aw.locked('daemon'):
                health = aw.daemon_health()
                self.assertTrue(health['unhealthy'])
                self.assertIn('STUCK', health['text'])
                self.assertIn('kill -KILL 123', health['text'])
                self.assertEqual(health['episode'], 100)
            self.targets('pid:7')
            with mock.patch.object(aw, 'ensure_daemon', return_value=False), \
                    contextlib.redirect_stdout(io.StringIO()) as output:
                aw.cmd_status(self.identity, True)
                aw.cmd_check(self.identity, 'demo')
            self.assertIn('last poll 16m ago', output.getvalue())

    def test_first_attempt_is_recorded_before_spawn_and_crash_loop_does_not_refresh(self):
        self.stale_health(poll=100, start=90)
        with mock.patch.object(aw, 'now', return_value=1000), mock.patch.object(aw.subprocess, 'Popen') as spawn:
            spawn.side_effect = lambda *a, **k: self.assertEqual(aw.progress_time('daemon.start'), 1000)
            aw.ensure_daemon()
            self.assertFalse(aw.daemon_health()['unhealthy'])
        with mock.patch.object(aw, 'now', return_value=1700), mock.patch.object(aw.subprocess, 'Popen'):
            aw.ensure_daemon()
            self.assertEqual(aw.progress_time('daemon.start'), 1000)
            self.assertIn('DOWN', aw.daemon_health()['text'])
            with aw.locked('daemon'):
                self.assertIn('STUCK', aw.daemon_health()['text'])
        self.put(os.path.join(aw.DATA, 'daemon.poll'), '123 1800\n')
        with mock.patch.object(aw, 'now', return_value=1900):
            aw.record_start()
        self.assertEqual(aw.progress_time('daemon.start'), 1900)

    def test_new_or_old_directory_without_poll_start_failure_is_down_after_grace(self):
        for old_start in (False, True):
            if old_start:
                self.put(os.path.join(aw.DATA, 'daemon.start'), '10\n')
            with mock.patch.object(aw, 'now', return_value=1000), mock.patch.object(aw.subprocess, 'Popen'):
                aw.ensure_daemon()
                start = aw.progress_time('daemon.start')
                if not old_start:
                    self.assertFalse(aw.daemon_health()['unhealthy'])
            with mock.patch.object(aw, 'now', return_value=start + 700):
                self.assertIn('DOWN', aw.daemon_health()['text'])
            os.unlink(os.path.join(aw.DATA, 'daemon.start'))

    def test_daemon_recorded_interval_controls_threshold_for_cron(self):
        self.stale_health(poll=100, interval=900)
        with mock.patch.object(aw, 'now', return_value=1100), mock.patch.object(aw, 'POLL', 60):
            self.assertFalse(aw.daemon_health()['unhealthy'])
        with mock.patch.object(aw, 'now', return_value=1241):
            self.assertTrue(aw.daemon_health()['unhealthy'])

    def test_poll_progress_only_written_on_completed_poll(self):
        self.put(self.path, '')
        daemon = aw.Daemon()
        def poll():
            daemon.stop = True
            raise RuntimeError('fake failed poll')
        try:
            with mock.patch.object(aw.signal, 'signal'), mock.patch.object(daemon, 'push_scheduler'), \
                    mock.patch.object(daemon, 'poll', side_effect=poll), contextlib.redirect_stdout(io.StringIO()):
                daemon.run()
        finally:
            daemon.lockf.close()
        self.assertEqual(aw.progress_time('daemon.poll'), 0)
        daemon = aw.Daemon()
        try:
            with mock.patch.object(aw.signal, 'signal'), mock.patch.object(daemon, 'push_scheduler'), \
                    mock.patch.object(daemon, 'poll', side_effect=lambda: setattr(daemon, 'stop', True)), \
                    contextlib.redirect_stdout(io.StringIO()):
                daemon.run()
        finally:
            daemon.lockf.close()
        self.assertGreater(aw.progress_time('daemon.poll'), 0)
        self.assertEqual(len(aw.read(os.path.join(aw.DATA, 'daemon.pid')).split()), 3)

    def test_pull_claims_once_per_episode_under_lease_lock_and_preserves_other_lease_names(self):
        self.targets('pid:7')
        lease = self.pull()
        self.stale_health()
        os.makedirs(aw.set_dir('x.health'))
        other = self.put(os.path.join(aw.LEASES, 'set-x.health'), 'another lease\n')
        with mock.patch.object(aw, 'now', return_value=1100):
            h = aw.daemon_health()
            results = []
            threads = [threading.Thread(target=lambda: results.append(aw.deliver_pull(
                ['demo'], self.identity, 'wait', lease=lease, health=h))) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(2)
            self.assertEqual(sum(text is not None for text in results), 1)
            self.assertIn('WARNING daemon DOWN', next(text for text in results if text))
            self.assertEqual(aw.read(other), 'another lease\n')
            self.stale_health(poll=200, start=190)
            self.assertIsNotNone(aw.deliver_pull(['demo'], self.identity, 'wait', lease=lease, health=aw.daemon_health()))

    def test_pull_rechecks_lease_ownership_and_health_before_claim(self):
        self.targets('pid:7')
        lease = self.pull()
        self.stale_health()
        marker = os.path.join(aw.DATA, 'health', lease[0])
        with mock.patch.object(aw, 'now', return_value=1100):
            h = aw.daemon_health()
            self.put(os.path.join(aw.LEASES, lease[0]), 'new waiter\n')
            self.assertIsNone(aw.deliver_pull(['demo'], self.identity, 'wait', lease=lease, health=h))
            self.assertFalse(os.path.exists(marker))
            self.put(os.path.join(aw.LEASES, lease[0]), 'mine\n')
            aw.write_delivery('demo', {'mode': 'pull', 'agent': 'claude', 'session': 'someone-else'})
            self.assertIsNone(aw.deliver_pull(['demo'], self.identity, 'wait', lease=lease, health=h))
            self.pull()
            self.stale_health(poll=1090)
            self.assertIsNone(aw.deliver_pull(['demo'], self.identity, 'wait', lease=lease, health=h))
            self.assertFalse(os.path.exists(marker))

    def test_waiter_warns_on_ensure_failure_and_skips_health_without_active_targets(self):
        self.targets('pid:7')
        self.pull()
        with mock.patch.object(aw, 'ensure_daemon', side_effect=OSError('cannot spawn')), \
                mock.patch.object(aw, 'find_claude_pid', return_value=None), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(aw.waiter('wait', self.identity, 'demo'), 0)
        self.assertIn('DOWN', output.getvalue())
        self.assertIn('cannot spawn', output.getvalue())
        self.put(self.path, '')
        with mock.patch.object(aw, 'ensure_health') as health, contextlib.redirect_stdout(io.StringIO()):
            aw.waiter('wait', self.identity, 'demo')
        health.assert_not_called()

    def test_stream_prints_one_warning_for_each_episode(self):
        self.targets('pid:7')
        self.pull()
        clock = [1100]
        self.stale_health()
        def sleep(seconds):
            clock[0] += 31
            if clock[0] > 1160:
                self.stale_health(poll=200)
        with mock.patch.object(aw, 'now', side_effect=lambda: clock[0]), \
                mock.patch.object(aw, 'ensure_daemon', return_value=False), \
                mock.patch.object(aw.time, 'sleep', side_effect=sleep), contextlib.redirect_stdout(io.StringIO()) as output:
            aw.cmd_stream(self.identity, 125)
        self.assertEqual(output.getvalue().count('WARNING daemon DOWN'), 2)

    def test_host_mismatch_is_local_once_per_session_and_never_touches_shared_state(self):
        self.targets('pid:7')
        self.pull()
        self.put(os.path.join(aw.DATA, 'host'), 'other-host\n')
        before = {}
        for root, _, files in os.walk(aw.DATA):
            for file in files:
                path = os.path.join(root, file)
                before[path] = aw.read(path)
        identity = {'agent': 'claude', 'id': os.urandom(8).hex()}
        aw.write_delivery('demo', {'mode': 'pull', 'agent': 'claude', 'session': identity['id']})
        before[os.path.join(self.directory, 'delivery')] = aw.read(os.path.join(self.directory, 'delivery'))
        with contextlib.redirect_stderr(io.StringIO()) as output:
            self.assertEqual(aw.waiter('hook', identity, 'demo'), 2)
            self.assertEqual(aw.waiter('hook', identity, 'demo'), 0)
        self.assertEqual(output.getvalue().count('WARNING daemon DOWN'), 1)
        for path, text in before.items():
            self.assertEqual(aw.read(path), text)
        self.assertFalse(os.path.exists(os.path.join(aw.DATA, 'health')))
        self.assertFalse(os.path.exists(os.path.join(aw.LEASES, identity['id'])))

    def test_push_health_uses_command_adapter_empty_sequences_and_does_not_ack(self):
        self.targets('pid:7')
        self.stale_health()
        record = os.path.join(self.tmp.name, 'notifications')
        script = self.executable('notify', '''
            import json, os, sys
            with open(os.environ['RECORD'], 'a') as f:
                f.write(json.dumps([os.environ['AW_SEQ_FIRST'], os.environ['AW_SEQ_LAST'],
                                    json.load(open(os.environ['AW_EVENTS_FILE'])), sys.stdin.read()]) + '\\n')
        ''')
        aw.write_delivery('demo', {'mode': 'push', 'adapter': 'command', 'argv': [script], 'host': socket.gethostname()})
        S = self.state()
        with mock.patch.object(aw, 'now', return_value=1):
            S.emit('FAIL', 'job', 'failed')
        S.flush()
        with mock.patch.dict(os.environ, {'RECORD': record}), \
                mock.patch.object(aw, 'now', return_value=1100), \
                mock.patch.object(aw, 'ensure_daemon', return_value=False), contextlib.redirect_stdout(io.StringIO()):
            aw.main(['ensure'])
            aw.main(['ensure'])
            self.assertEqual(aw.ack_cursor('demo')[0], 0)
            rows = [json.loads(line) for line in aw.read(record).splitlines()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][:3], ['', '', []])
            self.assertIn('DOWN', rows[0][3])
            marker = aw.read(os.path.join(self.directory, 'health'))
            with mock.patch.object(aw, 'deliver_command', return_value=('ok', '')):
                aw.deliver_push('demo')
            self.assertEqual(aw.read(os.path.join(self.directory, 'health')), marker)
            self.assertEqual(aw.ack_cursor('demo')[0], 1)

    def test_push_rechecks_episode_destination_pause_backoff_and_reuses_failures(self):
        self.targets('pid:7')
        self.stale_health()
        delivery = {'mode': 'push', 'adapter': 'codex', 'thread': 'first', 'host': socket.gethostname()}
        aw.write_delivery('demo', delivery)
        with mock.patch.object(aw, 'now', return_value=1100), \
                mock.patch.object(aw, 'deliver_codex', return_value=('ok', 'receipt')) as send:
            h = aw.daemon_health()
            aw.deliver_push('demo', h)
            aw.deliver_push('demo', h)
            self.assertEqual(send.call_count, 1)
            delivery['thread'] = 'second'
            aw.write_delivery('demo', delivery)
            aw.deliver_push('demo', h)
            self.assertEqual(send.call_count, 2)
            self.assertEqual(send.call_args.args[0]['thread'], 'second')
            self.stale_health(poll=200)
            aw.deliver_push('demo', h)
            self.assertEqual(send.call_count, 2)
            h = aw.daemon_health()
            send.return_value = ('retry', 'offline')
            aw.deliver_push('demo', h)
            self.assertEqual(aw.delivery_state('demo')['attempts'], 1)
            aw.deliver_push('demo', h)
            self.assertEqual(send.call_count, 3)
            self.put(os.path.join(self.directory, 'delivery_state.json'), '{}')
            send.return_value = ('fatal', 'missing thread')
            aw.deliver_push('demo', h)
            self.assertTrue(aw.delivery_state('demo')['paused'])
            aw.deliver_push('demo', h)
            self.assertEqual(send.call_count, 4)
            self.put(os.path.join(self.directory, 'delivery_state.json'), '{}')
            self.stale_health(poll=1090)
            aw.deliver_push('demo', h)
            self.assertEqual(send.call_count, 4)

    def test_blocked_old_pull_cannot_deliver_after_lease_replacement(self):
        self.targets('pid:7')
        lease = self.pull()
        self.stale_health()
        results, entered = [], threading.Event()
        with mock.patch.object(aw, 'now', return_value=1100):
            health = aw.daemon_health()
            def old_waiter():
                entered.set()
                results.append(aw.deliver_pull(['demo'], self.identity, 'wait', lease=lease, health=health))
            with aw.locked('set-demo'):
                worker = threading.Thread(target=old_waiter)
                worker.start()
                self.assertTrue(entered.wait(1))
                with aw.locked('lease-' + lease[0]):
                    self.put(os.path.join(aw.LEASES, lease[0]), 'new-token\n')
            worker.join(2)
            self.assertEqual(results, [None])
            text = aw.deliver_pull(['demo'], self.identity, 'wait', lease=(lease[0], 'new-token'), health=health)
            self.assertIn('WARNING', text)
            self.assertIsNone(aw.deliver_pull(['demo'], self.identity, 'wait',
                                            lease=(lease[0], 'new-token'), health=health))

    def test_push_switch_while_waiting_for_lock_sends_once_to_current_destination(self):
        self.stale_health()
        delivery = {'mode': 'push', 'adapter': 'codex', 'thread': 'old', 'host': socket.gethostname()}
        aw.write_delivery('demo', delivery)
        entered = threading.Event()
        with mock.patch.object(aw, 'now', return_value=1100), \
                mock.patch.object(aw, 'deliver_codex', return_value=('ok', 'receipt')) as send:
            health = aw.daemon_health()
            def send_health():
                entered.set()
                aw.deliver_push('demo', health)
            with aw.locked('set-demo'):
                worker = threading.Thread(target=send_health)
                worker.start()
                self.assertTrue(entered.wait(1))
                delivery['thread'] = 'new'
                aw.write_delivery('demo', delivery)
            worker.join(2)
            aw.deliver_push('demo', health)
        self.assertEqual(send.call_count, 1)
        self.assertEqual(send.call_args.args[0]['thread'], 'new')



if __name__ == '__main__':
    unittest.main()
