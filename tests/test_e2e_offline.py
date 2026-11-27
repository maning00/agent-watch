import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest

os.environ['AW_CONFIG'] = os.devnull
os.environ['AW_DATA'] = os.path.join(tempfile.gettempdir(), 'aw-e2e-import-%d' % os.getpid())
import aw


class OfflineEndToEndTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = os.path.join(self.tmp.name, 'state')
        self.fake = os.path.join(self.tmp.name, 'fake')
        self.bin = os.path.join(self.tmp.name, 'bin')
        os.makedirs(self.fake)
        os.makedirs(self.bin)
        self.old = aw.DATA, aw.SETS, aw.LEASES
        aw.DATA = self.data
        aw.SETS = os.path.join(self.data, 'sets')
        aw.LEASES = os.path.join(self.data, 'leases')
        self.children, self.waiters = [], []
        self.env = os.environ.copy()
        for key in ('AW_SESSION', 'AW_SET', 'CLAUDE_CODE_SESSION_ID', 'CODEX_THREAD_ID'):
            self.env.pop(key, None)
        self.env.update({
            'AW_DATA': self.data,
            'AW_CONFIG': os.devnull,
            'AW_FAKE': self.fake,
            'AW_POLL': '0.04',
            'AW_SETTLE_SCALE': '0.002',
            'AW_HB': '0.65',
            'AW_ERRCOOL': '0.35',
            'AW_TAIL_GRACE': '5',
            'AW_SESSION': 'claude:case-session',
            'AW_SCONTROL': self.executable('scontrol', """
                import os, sys
                job = sys.argv[-1]
                path = os.path.join(os.environ['AW_FAKE'], 'slurm_' + job)
                try:
                    state = open(path).read().strip()
                except OSError:
                    state = 'GONE'
                if state == 'GONE':
                    print('Invalid job id specified', file=sys.stderr)
                    sys.exit(1)
                print('JobId=%s %s' % (job, state))
            """),
            'AW_SACCT': self.executable('sacct', """
                import sys
                sys.exit(0)
            """),
            'PATH': self.bin + os.pathsep + os.environ.get('PATH', ''),
        })
        self.executable('docker', """
            import json, os, sys
            name = sys.argv[-1]
            path = os.path.join(os.environ['AW_FAKE'], 'docker_' + name + '.json')
            try:
                print(open(path).read())
            except OSError:
                print('No such container', file=sys.stderr)
                sys.exit(1)
        """, directory=self.bin)
        self.daemon = subprocess.Popen([sys.executable, aw.__file__, 'daemon'], env=self.env,
                                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                       stderr=subprocess.DEVNULL)
        self.assertTrue(self.wait_until(lambda: aw.daemon_alive()[0], 3), 'daemon did not acquire its lock')

    def tearDown(self):
        for proc in self.waiters + self.children:
            if proc.poll() is None:
                proc.terminate()
        for proc in self.waiters + self.children:
            if proc.poll() is None:
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        if self.daemon.poll() is None:
            self.daemon.terminate()
            try:
                self.daemon.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.daemon.kill()
                self.daemon.wait()
        aw.DATA, aw.SETS, aw.LEASES = self.old
        self.tmp.cleanup()

    def executable(self, name, body, directory=None):
        path = os.path.join(directory or self.fake, name)
        with open(path, 'w') as f:
            f.write('#!%s\n' % sys.executable)
            f.write(textwrap.dedent(body))
        os.chmod(path, 0o700)
        return path

    def wait_until(self, predicate, timeout=2):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.02)
        return bool(predicate())

    def cli(self, args, identity='claude', input_text=None, timeout=5):
        env = self.env.copy()
        env.pop('AW_SESSION', None)
        env.pop('CLAUDE_CODE_SESSION_ID', None)
        env.pop('CODEX_THREAD_ID', None)
        if identity == 'claude':
            env['CLAUDE_CODE_SESSION_ID'] = 'case-session'
        result = subprocess.run([sys.executable, aw.__file__] + list(args), input=input_text,
                                capture_output=True, text=True, env=env, timeout=timeout)
        return result

    def add(self, *target, setname='events', identity='claude'):
        result = self.cli(['add', '--set', setname] + list(target), identity=identity)
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)

    def child(self):
        proc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])
        self.children.append(proc)
        return proc

    def write_state(self, name, content):
        path = os.path.join(self.fake, name)
        temp = path + '.tmp'
        with open(temp, 'w') as f:
            f.write(content)
        os.replace(temp, path)

    def write_docker(self, status, code=0):
        path = os.path.join(self.fake, 'docker_box.json')
        with open(path, 'w') as f:
            json.dump([{'State': {'Status': status, 'ExitCode': code, 'OOMKilled': False,
                                  'StartedAt': 'now'}, 'RestartCount': 0}], f)

    def events(self, name='events'):
        return aw.load_events(name, (0, 0))

    def wait_event(self, typ, name=None, message=None, timeout=3):
        found = []

        def match():
            found[:] = [e for e in self.events() if e['type'] == typ and
                        (name is None or e['name'] == name) and
                        (message is None or message in e['msg'])]
            return bool(found)

        self.assertTrue(self.wait_until(match, timeout), 'missing %s event for %s; events=%r; state=%s' %
                        (typ, name, self.events(), aw.read(os.path.join(aw.SETS, 'events', 'state.json'))))
        return found[-1]

    def test_event_state_machine_and_hook_delivery(self):
        self.write_state('slurm_101', 'JobState=PENDING Reason=Priority Restarts=0 NodeList=(null) ExitCode=0:0 RunTime=00:00:00')
        self.write_state('slurm_102', 'GONE')
        self.write_state('slurm_103', 'JobState=RUNNING Reason=None Restarts=0 NodeList=node-b ExitCode=0:0 RunTime=00:00:00')
        self.write_state('slurm_104', 'JobState=RUNNING Reason=None Restarts=0 NodeList=node-c ExitCode=0:0 RunTime=00:00:00')
        self.add('slurm:101', 'name=job')
        self.add('slurm:102', 'name=unknown')
        self.add('slurm:103', 'name=vanish')
        self.add('slurm:104', 'name=overdue', 'max=0.18s')
        self.wait_event('ADDED', 'job')
        self.wait_event('LOST', 'unknown')
        self.wait_event('ADDED', 'vanish')
        self.write_state('slurm_101', 'JobState=RUNNING Reason=None Restarts=0 NodeList=node-a ExitCode=0:0 RunTime=00:00:00')
        self.wait_event('START', 'job')
        self.write_state('slurm_101', 'JobState=PENDING Reason=Requeue Restarts=1 NodeList=(null) ExitCode=0:0 RunTime=00:00:00')
        self.wait_event('REQUEUE', 'job')
        self.write_state('slurm_101', 'JobState=FAILED Reason=NonZeroExitCode Restarts=1 NodeList=node-a ExitCode=1:0 RunTime=00:00:02')
        self.wait_event('FAIL', 'job')
        self.write_state('slurm_103', 'GONE')
        self.wait_event('LOST', 'vanish')
        self.wait_event('OVERDUE', 'overdue')

        progress = os.path.join(self.tmp.name, 'progress.log')
        with open(progress, 'w') as f:
            f.write('initial\n')
        self.add('file:' + progress, 'name=progress', 'stall=0.18s', 'done=ALL_DONE')
        self.wait_event('STALL', 'progress')
        with open(progress, 'a') as f:
            f.write('work resumed\n')
        self.wait_event('RESUMED', 'progress')
        with open(progress, 'a') as f:
            f.write('ALL_DONE\n')
        self.wait_event('DONE', 'progress')

        errors = os.path.join(self.tmp.name, 'errors.log')
        open(errors, 'w').close()
        self.add('file:' + errors, 'name=errors', 'stall=0')
        with open(errors, 'a') as f:
            f.write('ERROR first\n')
        self.wait_event('ERROR', 'errors', '1 new match')
        with open(errors, 'a') as f:
            f.write('ERROR second\nERROR third\n')
        self.wait_event('ERROR', 'errors', '+2 more match')

        rc_child = self.child()
        rc_file = os.path.join(self.tmp.name, 'rc.txt')
        self.add('pid:' + str(rc_child.pid), 'name=rc-exit', 'rc=' + rc_file, 'stall=0')
        self.wait_event('ADDED', 'rc-exit')
        with open(rc_file, 'w') as f:
            f.write('7\n')
        rc_child.terminate()
        rc_child.wait()
        self.wait_event('FAIL', 'rc-exit', 'rc=7')

        done_child = self.child()
        done_log = os.path.join(self.tmp.name, 'done.log')
        open(done_log, 'w').close()
        self.add('pid:' + str(done_child.pid), 'name=missing-done', 'log=' + done_log,
                 'done=COMPLETE', 'stall=0')
        self.wait_event('ADDED', 'missing-done')
        done_child.terminate()
        done_child.wait()
        self.wait_event('FAIL', 'missing-done', 'WITHOUT done marker')

        self.write_docker('running')
        self.add('docker:box', 'name=container', 'stall=0')
        self.wait_event('ADDED', 'container')
        self.write_docker('exited', 7)
        self.wait_event('FAIL', 'container', 'code=7')

        targets = os.path.join(aw.SETS, 'events', 'targets')
        with open(targets, 'a') as f:
            f.write('unknown-kind:3\n')
        self.wait_event('CONFIG', 'events', 'targets file errors')
        time.sleep(0.18)
        self.assertEqual(sum(1 for e in self.events() if e['type'] == 'CONFIG' and
                             'targets file errors' in e['msg']), 1)
        late = os.path.join(self.tmp.name, 'late.log')
        with open(late, 'w') as f:
            f.write('created\n')
        self.add('file:' + late, 'name=late', 'stall=0.35s')
        self.wait_event('ADDED', 'late')
        removed = self.cli(['rm', '--set', 'events', 'late'])
        self.assertEqual(removed.returncode, 0, removed.stderr)
        time.sleep(0.42)
        self.assertFalse(any(e['type'] == 'STALL' and e['name'] == 'late' for e in self.events()))

        hook = self.cli(['hook'], input_text='{"session_id":"case-session"}')
        self.assertEqual(hook.returncode, 2, hook.stderr)
        self.assertIn('[aw', hook.stderr)
        self.assertTrue(any(tag in hook.stderr for tag in ('FAIL', 'LOST', 'OVERDUE')))

    def test_waiter_replacement_and_heartbeat(self):
        sleeper = self.child()
        self.add('pid:' + str(sleeper.pid), 'name=heartbeat', 'stall=0', setname='waiting', identity='none')
        old = subprocess.Popen([sys.executable, aw.__file__, 'wait', '--set', 'waiting'], env=self.env.copy(),
                               stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.waiters.append(old)
        lease = os.path.join(self.data, 'leases', 'set-waiting')
        self.assertTrue(self.wait_until(lambda: os.path.exists(lease), 2), 'first waiter did not arm')
        newer = subprocess.Popen([sys.executable, aw.__file__, 'wait', '--set', 'waiting'], env=self.cli_env('none'),
                                 stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.waiters.append(newer)
        old_out, old_err = old.communicate(timeout=2)
        self.assertIn('superseded', old_out + old_err)
        new_out, new_err = newer.communicate(timeout=3)
        self.assertEqual(newer.returncode, 0, new_err)
        self.assertIn('heartbeat', new_out)
        self.assertIn('re-run: %s wait --set waiting' % os.path.realpath(aw.__file__), new_out)

    def cli_env(self, identity):
        env = self.env.copy()
        env.pop('AW_SESSION', None)
        env.pop('CLAUDE_CODE_SESSION_ID', None)
        env.pop('CODEX_THREAD_ID', None)
        if identity == 'claude':
            env['CLAUDE_CODE_SESSION_ID'] = 'case-session'
        return env


if __name__ == '__main__':
    unittest.main()
