"""Focused offline regressions for the implementation review."""
import contextlib
import errno
import io
import json
import os
import re
import socket
import subprocess
import sys
import textwrap
import threading
from types import SimpleNamespace
from unittest import mock

import aw
from test_extensions import Workspace


class ReviewFixTest(Workspace):
    def scan(self, path, off=0, rules=None):
        return aw._probe_ns['_scan'](path, off, aw._probe_ns['_rules'](rules or {'err': 'ERROR|Traceback'}), 8 << 20)

    def test_cr_lf_crlf_records_and_file_offsets(self):
        data = (b'progress\r' * 19000 + b'Traceback (most recent call last)\r\nNOTE one\nDONE\rpartial')
        path = os.path.join(self.tmp.name, 'log')
        with open(path, 'wb') as f:
            f.write(data)
        rules = {'err': aw.DEFAULT_ERR, 'note': 'NOTE', 'done': 'DONE'}
        result = self.scan(path, rules=rules)
        self.assertEqual(result['counts'], {'err': 1, 'note': 1, 'done': 1})
        self.assertEqual(result['off'], len(data) - len(b'partial'))
        scanner = aw._probe_ns['_Scanner'](aw._probe_ns['_rules'](rules))
        for pos in range(0, len(data), 77):
            scanner.feed(data[pos:pos + 77])
        self.assertEqual(scanner.finish()['counts'], result['counts'])
        # A CRLF pair split across polls must not create an extra empty record.
        self.put(path, 'ERROR\r')
        result = self.scan(path, rules={'err': '^$|ERROR'})
        self.assertEqual(result['off'], 6)
        with open(path, 'ab') as f:
            f.write(b'\nERROR\r\nunfinished')
        following = self.scan(path, off=result['off'], rules={'err': '^$|ERROR'})
        self.assertEqual(following['counts']['err'], 1)
        self.assertEqual(following['off'], 14)

    def test_oversized_record_skip_survives_chunk_boundaries_and_delimiters(self):
        for ending in (b'\r', b'\n', b'\r\n'):
            scanner = aw._probe_ns['_Scanner'](aw._probe_ns['_rules']({'err': 'ERROR'}))
            scanner.feed(b'ERROR' + b'x' * 65531)  # Exactly the limit, still incomplete.
            scanner.feed(b'one more')
            scanner.feed(ending[:1])
            scanner.feed(ending[1:] + b'ERROR real' + ending)
            result = scanner.finish()
            self.assertNotIn('error', result)
            self.assertEqual(result['counts']['err'], 1)
            self.assertEqual(result['examples']['err'], 'ERROR real')

    def test_file_and_rc_errors_do_not_poison_other_sets(self):
        bad_log = os.path.join(self.tmp.name, 'not-regular')
        os.mkdir(bad_log)
        self.targets('file:%s\npid:7 rc=%s' % (bad_log, bad_log))
        good = self.put(os.path.join(self.tmp.name, 'good.log'), 'ERROR observed\n')
        os.makedirs(aw.set_dir('good'))
        self.put(os.path.join(aw.set_dir('good'), 'targets'), 'file:' + good)
        with mock.patch.object(aw, 'UNREACH', 0), \
                mock.patch.object(aw, 'probe_pid', return_value={'alive': False, 'start': None}):
            self.daemon.poll()
        bad, good_state = self.state(), aw.SetState('good')
        self.assertEqual(good_state.st['targets']['file:' + good]['phase'], 'running')
        self.assertEqual(good_state.st['hosts']['local'], {})
        self.assertNotIn('phase', bad.st['targets']['pid:7'])
        warnings = [e for e in self.events() if e['type'] == 'UNREACH']
        self.assertEqual(len(warnings), 1)
        self.assertIn('(2 target(s) frozen)', warnings[0]['msg'])
        self.assertFalse(any(e['type'] == 'UNREACH' for e in aw.load_events('good', 0)))
        self.assertIsNone(aw.probe_error({'files': {'k': {'p': {'error': 'denied'}}},
                                           'rc': {'other': {'error': 'denied'}}}))
        with mock.patch.object(aw, 'now', return_value=100000):
            self.assertNotIn('probe failing', ' '.join(aw.status_lines('good')[0]))

    def test_remote_file_survives_all_failed_slurm_queries(self):
        log = self.put(os.path.join(self.tmp.name, 'remote.log'), 'ERROR observed\n')
        os.makedirs(aw.set_dir('jobs'))
        self.put(os.path.join(aw.set_dir('jobs'), 'targets'), 'slurm:1 host=remote')
        def remote(dest, spec):
            result = aw.probe_local(dict(spec, slurm=[]))
            result['slurm'] = {'1': {'src': 'error', 'err': 'controller down'}}
            return result, None
        with mock.patch.dict(aw.HOSTS, {'remote': 'login.example.org'}), \
                mock.patch.object(aw, 'probe_remote', side_effect=remote), mock.patch.object(aw, 'UNREACH', 0):
            self.targets('file:%s host=remote' % log)
            self.daemon.poll()
        self.assertEqual(self.state().st['targets']['file:' + log]['phase'], 'running')
        self.assertEqual(self.state().st['hosts']['host:remote'], {})
        self.assertIn('ERROR', [e['type'] for e in self.events()])
        self.assertFalse(any(e['type'] == 'UNREACH' for e in self.events()))
        warnings = [e for e in aw.load_events('jobs', 0) if e['type'] == 'UNREACH']
        self.assertEqual(len(warnings), 1)
        self.assertIn('(1 target(s) frozen)', warnings[0]['msg'])

    def test_warning_filter_validation_is_not_used_by_probe_workers(self):
        rules = aw.rules_for({'done': 'DONE'}, '')
        path = self.put(os.path.join(self.tmp.name, 'log'), 'DONE\n')
        spec = {'files': [{'key': 'k', 'globs': [path], 'offs': {}, 're': rules}]}
        with mock.patch.object(aw.warnings, 'catch_warnings', side_effect=AssertionError('worker warning filter')) as filters:
            result, errors = self.daemon.probe_phase({('local', 'logs'): (aw.probe_local, (spec,))})
        filters.assert_not_called()
        self.assertFalse(errors)
        self.assertEqual(result[('local', 'logs')]['files']['k'][path]['counts']['done'], 1)

    def test_symlinked_data_root_supports_add_rm_cmd_and_doctor(self):
        root = os.path.join(self.tmp.name, 'real')
        alias = os.path.join(self.tmp.name, 'alias')
        os.mkdir(root)
        os.symlink(root, alias)
        code = '''
            import contextlib, io, json, os
            from unittest import mock
            import aw
            with mock.patch.object(aw, 'ensure_daemon', return_value=False), contextlib.redirect_stdout(io.StringIO()):
                added = aw.main(['add', '--set', 'linked', 'cmd:job', 'run=printf done'])
                aw.Daemon().poll()
                phase = aw.SetState('linked').st['targets']['cmd:job']['phase']
                removed = aw.main(['rm', '--set', 'linked', 'cmd:job'])
                with mock.patch.object(aw.shutil, 'which', return_value=None), mock.patch.object(aw, 'CODEX_BIN', 'missing-command'):
                    checked = aw.doctor()
            print(json.dumps([aw.DATA, aw.SETS, aw.LEASES, added, phase, removed, checked]))
        '''
        env = dict(os.environ, AW_DATA=alias, AW_CONFIG=os.devnull)
        for key in ('AW_SESSION', 'CLAUDE_CODE_SESSION_ID', 'CODEX_THREAD_ID', 'AW_SET'):
            env.pop(key, None)
        p = subprocess.run([sys.executable, '-c', textwrap.dedent(code)], env=env,
                           capture_output=True, text=True, timeout=4)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertEqual(json.loads(p.stdout), [root, root + '/sets', root + '/leases', 0, 'ended', 0, 0])

    def test_remote_ssh_timeout_is_110_seconds(self):
        result = SimpleNamespace(returncode=0, stdout='{"slurm": {}, "files": {}}', stderr='')
        with mock.patch.object(aw.subprocess, 'run', return_value=result) as run:
            value, error = aw.probe_remote('login.example.org', {})
        self.assertIsNone(error)
        self.assertEqual(run.call_args.kwargs['timeout'], 110)
        self.assertEqual(value['slurm'], {})

    def test_ensure_launch_failure_is_immediate_down_deduplicated_and_nonzero(self):
        self.stale_health()
        aw.write_delivery('demo', {'mode': 'push', 'adapter': 'command', 'argv': ['/unused'],
                                   'host': socket.gethostname()})
        with mock.patch.object(aw, 'now', return_value=150), \
                mock.patch.object(aw, 'ensure_daemon', side_effect=OSError('launch failed')), \
                mock.patch.object(aw, 'deliver_command', return_value=('ok', '')) as send, \
                contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(aw.main(['ensure']), 1)
            self.assertEqual(aw.main(['ensure']), 1)
        self.assertEqual(send.call_count, 1)
        self.assertIn('DOWN', output.getvalue())
        self.assertIn('launch failed', output.getvalue())
        with mock.patch.object(aw, 'now', return_value=150), \
                mock.patch.object(aw, 'ensure_daemon', return_value=False), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(aw.main(['ensure']), 0)
        with mock.patch.object(aw, 'now', return_value=1100), aw.locked('daemon'), \
                mock.patch.object(aw, 'ensure_daemon', return_value=False), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(aw.main(['ensure']), 1)

    def test_rm_keeps_malformed_lines_and_reuses_checked_text(self):
        malformed = '  cmd:broken run="unterminated'
        self.put(self.path, 'pid:7 name="good name"\n' + malformed + '\npid:8\n')
        original_read = aw.read
        def read(path, *args):
            self.assertNotEqual(path, self.path, 'rm must reuse targets_text content')
            return original_read(path, *args)
        with mock.patch.object(aw, 'read', side_effect=read), \
                mock.patch.object(aw, 'ensure_daemon', return_value=False), \
                mock.patch.dict(os.environ, {}, clear=True), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(aw.main(['rm', '--set', 'demo', 'good name']), 0)
        self.assertEqual(aw.read(self.path), malformed + '\npid:8\n')

    def test_health_only_claim_runs_once_per_sample_without_quiet(self):
        self.targets('pid:7')
        self.pull()
        self.stale_health()
        os.makedirs(os.path.join(aw.DATA, 'health'))
        self.put(os.path.join(aw.DATA, 'health', self.identity['id']), '100.0\n')
        clock = [1100]
        class StopLoop(Exception):
            pass
        def sleep(seconds):
            clock[0] += seconds
            if clock[0] >= 1170:
                raise StopLoop()
        with mock.patch.object(aw, 'now', side_effect=lambda: clock[0]), \
                mock.patch.object(aw, 'POLL', 60), mock.patch.object(aw, 'HB', 10000), \
                mock.patch.object(aw, 'find_claude_pid', return_value=None), \
                mock.patch.object(aw, 'ensure_daemon', return_value=False), \
                mock.patch.object(aw.time, 'sleep', side_effect=sleep), \
                mock.patch.object(aw, 'deliver_pull', wraps=aw.deliver_pull) as deliver:
            with self.assertRaises(StopLoop):
                aw.waiter('wait', self.identity, 'demo')
        self.assertEqual(deliver.call_count, 3)
        lease = ('lease-test', 'mine')
        with mock.patch.object(aw, 'now', return_value=1100):
            text = aw.deliver_pull(['demo'], self.identity, 'wait', lease=lease, health=aw.daemon_health())
        self.assertNotIn('QUIET', text)
        self.assertNotIn('QUIET', aw.digest([], [], mode='check'))
        self.assertIn('QUIET', aw.digest([], [], quiet_for=10))

    def test_due_event_delivers_between_health_samples(self):
        self.targets('pid:7')
        self.pull()
        self.stale_health()
        os.makedirs(os.path.join(aw.DATA, 'health'))
        self.put(os.path.join(aw.DATA, 'health', self.identity['id']), '100.0\n')
        clock = [1100]
        def sleep(seconds):
            clock[0] += seconds
            if clock[0] == 1106:
                S = self.state()
                S.emit('FAIL', 'job', 'observed failure')
                S.flush()
            if clock[0] > 1110:
                self.fail('due event was not delivered between samples')
        with mock.patch.object(aw, 'now', side_effect=lambda: clock[0]), \
                mock.patch.object(aw, 'POLL', 60), mock.patch.dict(aw.SETTLE, {'urgent': 0}), \
                mock.patch.object(aw, 'find_claude_pid', return_value=None), \
                mock.patch.object(aw, 'ensure_daemon', return_value=False) as ensure, \
                mock.patch.object(aw.time, 'sleep', side_effect=sleep), \
                mock.patch.object(aw, 'deliver_pull', wraps=aw.deliver_pull) as deliver, \
                contextlib.redirect_stdout(io.StringIO()) as output:
            aw.waiter('wait', self.identity, 'demo')
        self.assertEqual(ensure.call_count, 1)
        self.assertEqual(deliver.call_count, 2)
        self.assertIsNone(deliver.call_args.args[-1])
        self.assertIn('FAIL', output.getvalue())
        self.assertNotIn('QUIET', output.getvalue())

    def test_pid_snapshot_precedes_log_and_rc_reads(self):
        for evidence in ('rc', 'done'):
            with self.subTest(evidence=evidence):
                log = self.put(os.path.join(self.tmp.name, evidence + '.log'), '')
                rc = os.path.join(self.tmp.name, 'exit-code')
                self.targets('pid:7 log=%s %s' % (log, 'rc=' + rc if evidence == 'rc' else 'done=COMPLETE'))
                self.put(os.path.join(self.directory, 'state.json'), '{}')
                self.put(os.path.join(self.directory, 'events.log'), '')
                alive, sampled = [True], []
                def pid(pid, want):
                    sampled.append(alive[0])
                    return {'alive': alive[0], 'start': 'original'}
                real_probe = aw.probe_local
                def files(spec):
                    self.assertTrue(sampled, 'PID must be sampled before any log task')
                    value = real_probe(spec)
                    # Exit after the task has taken its file snapshot.
                    self.put(rc, '7\n')
                    self.put(log, 'COMPLETE\n')
                    alive[0] = False
                    return value
                with mock.patch.object(aw, 'probe_pid', side_effect=pid), \
                        mock.patch.object(aw, 'probe_local', side_effect=files):
                    self.daemon.poll()
                    self.assertEqual(self.state().st['targets']['pid:7']['phase'], 'running')
                    self.assertFalse(any(e['type'] in ('END', 'FAIL') for e in self.events()))
                    self.daemon.poll()
                self.assertEqual(sampled, [True, False])
                terminal = [e for e in self.events() if e['type'] in ('END', 'FAIL')]
                self.assertEqual(len(terminal), 1)
                self.assertEqual(terminal[0]['type'], 'FAIL' if evidence == 'rc' else 'END')
                self.assertNotIn('unknown', terminal[0]['msg'])

    def test_unreadable_dangling_and_nonregular_targets_preserve_only_their_set(self):
        os.makedirs(aw.set_dir('good'))
        self.put(os.path.join(aw.set_dir('good'), 'targets'), 'cmd:healthy run=true')
        original_open = aw.os.open
        unreadable = set()
        for index, failure in enumerate(('unreadable', 'dangling', 'directory', 'fifo')):
            name = 'bad' + str(index)
            directory = aw.set_dir(name)
            os.mkdir(directory)
            path = os.path.join(directory, 'targets')
            if failure == 'dangling':
                os.symlink(os.path.join(directory, 'missing'), path)
            elif failure == 'directory':
                os.mkdir(path)
            elif failure == 'fifo':
                os.mkfifo(path)
            else:
                self.put(path, 'cmd:old run=true')
                unreadable.add(path)
            old = {'cmd:old': {'phase': 'running', 'state': 'previous', 'files': {'old': {'off': 123}}}}
            S = aw.SetState(name)
            S.st['targets'] = old
            S.flush()
            def open_fd(candidate, *args, **kwargs):
                if candidate in unreadable:
                    raise PermissionError(errno.EACCES, 'denied', candidate)
                return original_open(candidate, *args, **kwargs)
            with mock.patch.object(aw.os, 'open', side_effect=open_fd), \
                    mock.patch.object(aw, 'probe_cmd', return_value={'word': 'running', 'detail': ''}) as command:
                self.daemon.poll()
                self.daemon.poll()
                act, done, errors = aw.status_lines(name)
                self.assertTrue(errors)
                self.assertIn('previous', ' '.join(act))
            self.assertEqual(aw.SetState(name).st['targets'], old)
            configs = [e for e in aw.load_events(name, 0) if e['type'] == 'CONFIG']
            self.assertEqual(len(configs), 1, (failure, configs))
            self.assertEqual(aw.SetState('good').st['targets']['cmd:healthy']['phase'], 'running')
            self.assertEqual(command.call_count, 2)

    def test_unsafe_command_delivery_pauses_events_and_health_without_executing(self):
        self.stale_health()
        delivery = {'mode': 'push', 'adapter': 'command', 'argv': ['/unused'], 'host': socket.gethostname()}
        aw.write_delivery('demo', delivery)
        path = os.path.join(self.directory, 'delivery')
        S = self.state()
        with mock.patch.object(aw, 'now', return_value=1):
            S.emit('FAIL', 'job', 'failure')
        S.flush()
        for unsafe in (aw.DATA, aw.SETS, self.directory, path):
            mode = os.stat(unsafe).st_mode & 0o777
            os.chmod(unsafe, mode | 0o020)
            try:
                for health in (False, True):
                    self.put(os.path.join(self.directory, 'delivery_state.json'), '{}')
                    with mock.patch.object(aw, 'now', return_value=1100), \
                            mock.patch.object(aw, 'deliver_command') as send:
                        aw.deliver_push('demo', aw.daemon_health() if health else None)
                    send.assert_not_called()
                    self.assertTrue(aw.delivery_state('demo')['paused'])
                    self.assertIn('unsafe command delivery', aw.delivery_state('demo')['last_error'])
                    self.assertEqual(aw.ack_cursor('demo')[0], 0)
                    self.assertFalse(os.path.exists(os.path.join(self.directory, 'health')))
            finally:
                os.chmod(unsafe, mode)

    def test_command_delivery_symlink_owner_and_same_descriptor(self):
        delivery = {'mode': 'push', 'adapter': 'command', 'argv': ['/old'], 'host': socket.gethostname()}
        aw.write_delivery('demo', delivery)
        path = os.path.join(self.directory, 'delivery')
        original = path + '.original'
        S = self.state()
        with mock.patch.object(aw, 'now', return_value=1):
            S.emit('FAIL', 'job', 'failure')
        S.flush()
        os.rename(path, original)
        os.symlink(original, path)
        with mock.patch.object(aw, 'deliver_command') as send:
            aw.deliver_push('demo')
        send.assert_not_called()
        self.assertTrue(aw.delivery_state('demo')['paused'])
        os.unlink(path)
        os.rename(original, path)
        self.put(os.path.join(self.directory, 'delivery_state.json'), '{}')
        real_fstat = aw.os.fstat
        def wrong_owner(fd):
            st = real_fstat(fd)
            return SimpleNamespace(st_mode=st.st_mode, st_uid=st.st_uid + 1)
        with mock.patch.object(aw.os, 'fstat', side_effect=wrong_owner), \
                mock.patch.object(aw, 'deliver_command') as send:
            aw.deliver_push('demo')
        send.assert_not_called()
        self.assertTrue(aw.delivery_state('demo')['paused'])
        self.put(os.path.join(self.directory, 'delivery_state.json'), '{}')
        def replaced_after_check(fd):
            st = real_fstat(fd)
            self.put(original, json.dumps(dict(delivery, argv=['/injected'])))
            os.replace(original, path)
            return st
        with mock.patch.object(aw.os, 'fstat', side_effect=replaced_after_check), \
                mock.patch.object(aw, 'deliver_command', return_value=('ok', '')) as send:
            aw.deliver_push('demo')
        send.assert_called_once()
        self.assertEqual(send.call_args.args[1]['argv'], ['/old'])

    def test_internal_task_namespaces_do_not_collide_with_local_or_slurm_aliases(self):
        seen = {}
        def phase(tasks):
            seen.update(tasks)
            return {}, {key: 'offline' for key in tasks}
        with mock.patch.dict(aw.HOSTS, {'local': 'first.example.org', 'slurm': 'second.example.org'}):
            t = self.targets('slurm:1\nslurm:2 host=slurm\nlocal:3\nfile:/tmp/remote host=local\nfile:/tmp/local')
            self.assertFalse(t[0]['remote'])
            self.assertTrue(all(x['remote'] for x in t[1:4]))
            with mock.patch.object(self.daemon, 'probe_phase', side_effect=phase):
                self.daemon.poll()
        self.assertEqual(set(seen), {('local', 'slurm'), ('local', 'logs'), ('host', 'local'), ('host', 'slurm')})
        self.assertIs(seen[('host', 'local')][0], aw.probe_remote)
        self.assertIs(seen[('host', 'slurm')][0], aw.probe_remote)
        self.assertIs(seen[('local', 'slurm')][0], aw.probe_local)
        self.assertEqual(seen[('host', 'slurm')][1][0], 'second.example.org')
        self.assertEqual(seen[('local', 'slurm')][1][0]['slurm'], ['1'])
        self.assertNotEqual(aw.probe_health_key(('local', 'slurm')), aw.probe_health_key(('host', 'slurm')))
        self.assertNotEqual(aw.probe_health_key(('local', 'logs')), aw.probe_health_key(('host', 'local')))

    def test_all_regex_compile_failures_normalize_and_global_extra_falls_back(self):
        compile_regex = re.compile
        for exception in (re.error, OverflowError, RecursionError, ValueError):
            def compile(pattern, *args, **kwargs):
                if 'bad_extra' in pattern:
                    raise exception('invalid expression')
                return compile_regex(pattern, *args, **kwargs)
            with self.subTest(exception=exception), mock.patch.object(aw, 'ERR_EXTRA', 'bad_extra'), \
                    mock.patch.object(aw.re, 'compile', side_effect=compile), \
                    mock.patch.object(aw, 'probe_pid', return_value={'alive': True, 'start': 'start'}):
                self.targets('pid:7')
                self.daemon.poll()
                self.daemon.poll()
                self.assertEqual(self.state().st['targets']['pid:7']['phase'], 'running')
                self.assertIn('extra ignored', aw.extra_error())
        self.assertEqual(sum(e['type'] == 'CONFIG' for e in self.events()), 1)
        with mock.patch.object(aw, 'ERR_EXTRA', 'a{999999999999999999999}'):
            self.targets('pid:7')  # Actual OverflowError on supported Python versions.

    def test_proc_unreadable_uses_kill_but_never_ps(self):
        for result, alive in ((None, True), (PermissionError(errno.EPERM, 'denied'), True),
                              (ProcessLookupError(errno.ESRCH, 'gone'), False)):
            with mock.patch.object(aw, 'read', return_value=''), \
                    mock.patch.object(aw.os.path, 'isdir', return_value=True), \
                    mock.patch.object(aw.os, 'kill', side_effect=result) as kill, \
                    mock.patch.object(aw.subprocess, 'run') as ps:
                self.assertEqual(aw.process_alive(7), alive)
                self.assertIsNone(aw.process_start(7))
            kill.assert_called_once_with(7, 0)
            ps.assert_not_called()

    def test_glob_skips_nonregular_entries_but_literal_reports_error(self):
        directory = os.path.join(self.tmp.name, 'logs')
        os.mkdir(directory)
        self.put(os.path.join(directory, 'regular'), 'ERROR real\n')
        os.mkdir(os.path.join(directory, 'subdirectory'))
        os.mkfifo(os.path.join(directory, 'fifo'))
        os.symlink(directory + '/missing', directory + '/dangling')
        spec = {'files': [{'key': 'k', 'globs': [directory + '/*'], 'offs': {}, 're': {'err': 'ERROR'}}]}
        result = aw.probe_local(spec)['files']['k']
        self.assertEqual(set(result), {directory + '/regular'})
        self.assertEqual(result[directory + '/regular']['counts']['err'], 1)
        spec['files'][0]['globs'] = [directory + '/subdirectory', directory + '/fifo']
        result = aw.probe_local(spec)['files']['k']
        self.assertTrue(all('error' in value for value in result.values()))
        self.assertEqual(len(result), 2)

    def test_daemon_spawn_inherits_resolved_root(self):
        with mock.patch.object(aw.subprocess, 'Popen') as spawn:
            aw.ensure_daemon()
        self.assertEqual(spawn.call_args.kwargs['env']['AW_DATA'], aw.DATA)

    def test_check_events_are_not_rendered_as_a_heartbeat(self):
        self.targets('pid:7')
        self.pull()
        S = self.state()
        S.emit('NOTE', 'job', 'progress')
        S.flush()
        with mock.patch.object(aw, 'ensure_daemon', return_value=False), contextlib.redirect_stdout(io.StringIO()) as output:
            aw.cmd_check(self.identity, 'demo')
        self.assertIn('NOTE', output.getvalue())
        self.assertNotIn('QUIET', output.getvalue())
        self.assertEqual(aw.ack_cursor('demo')[0], 1)
        self.assertFalse(aw.load_events('demo', aw.ack_cursor('demo')))

    def test_scheduler_pauses_nonregular_delivery_in_the_locked_worker(self):
        os.mkdir(os.path.join(self.directory, 'delivery'))
        finished = threading.Event()
        worker = self.daemon.push_worker
        def run(name):
            try:
                worker(name)
            finally:
                finished.set()
        with mock.patch.object(self.daemon, 'push_worker', side_effect=run), \
                mock.patch.object(aw.time, 'sleep', side_effect=lambda _: setattr(self.daemon, 'stop', True)), \
                mock.patch.object(aw, 'deliver_command') as send:
            self.daemon.push_scheduler()
            self.assertTrue(finished.wait(2))
        send.assert_not_called()
        self.assertTrue(aw.delivery_state('demo')['paused'])
        self.assertIn('regular file', aw.delivery_state('demo')['last_error'])

    def test_invalid_exit_code_encoding_is_an_owning_source_failure(self):
        path = os.path.join(self.tmp.name, 'exit-code')
        with open(path, 'wb') as f:
            f.write(b'\xff\xfe')
        self.targets('pid:7 rc=' + path)
        with mock.patch.object(aw, 'UNREACH', 0), \
                mock.patch.object(aw, 'probe_pid', return_value={'alive': False, 'start': None}):
            self.daemon.poll()
        self.assertNotIn('phase', self.state().st['targets']['pid:7'])
        warnings = [e for e in self.events() if e['type'] == 'UNREACH']
        self.assertEqual(len(warnings), 1)
        self.assertIn('(1 target(s) frozen)', warnings[0]['msg'])
        self.assertNotIn('CONFIG', [e['type'] for e in self.events()])

    def test_terminal_log_read_failure_does_not_count_as_frozen_state(self):
        path = os.path.join(self.tmp.name, 'not-regular')
        os.mkdir(path)
        self.targets('file:' + path)
        S = self.state()
        S.st['targets']['file:' + path] = {'phase': 'ended', 'state': 'done', 'ended_at': 1100}
        S.flush()
        with mock.patch.object(aw, 'now', return_value=1100), mock.patch.object(aw, 'UNREACH', 0):
            self.daemon.poll()
        warnings = [e for e in self.events() if e['type'] == 'UNREACH']
        self.assertEqual(len(warnings), 1)
        self.assertIn('probe failing for', warnings[0]['msg'])
