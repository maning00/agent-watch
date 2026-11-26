import json
import contextlib
import io
import os
import sys
import tempfile
import threading
import textwrap
import time
import unittest
from types import SimpleNamespace
from unittest import mock

os.environ['AW_CONFIG'] = os.devnull
os.environ['AW_DATA'] = os.path.join(tempfile.gettempdir(), 'aw-test-import-%d' % os.getpid())
import aw


class PushTest(unittest.TestCase):
    def setUp(self):
        self.old_umask = os.umask(0o077)
        self.tmp = tempfile.TemporaryDirectory()
        self.old = aw.DATA, aw.SETS, aw.CODEX_BIN
        aw.DATA = self.tmp.name
        aw.SETS = os.path.join(aw.DATA, "sets")
        os.makedirs(aw.SETS)
        self.name = "demo"
        self.directory = os.path.join(aw.SETS, self.name)
        os.makedirs(self.directory)
        self.addCleanup(self.cleanup)

    def cleanup(self):
        os.umask(self.old_umask)
        aw.DATA, aw.SETS, aw.CODEX_BIN = self.old
        self.tmp.cleanup()

    def event(self):
        row = {"seq": 1, "ts": time.time() - 600, "type": "FAIL", "cls": "urgent",
               "name": "job", "key": "pid:5", "msg": "finished"}
        with open(os.path.join(self.directory, "events.log"), "w") as f:
            f.write(json.dumps(row) + "\n")
        return row

    def configure(self, delivery):
        aw.write_delivery(self.name, dict(delivery, host=aw.socket.gethostname()))

    def script(self, body):
        path = os.path.join(self.tmp.name, "fake.py")
        with open(path, "w") as f:
            f.write("#!%s\n" % sys.executable)
            f.write(textwrap.dedent(body))
        os.chmod(path, 0o700)
        return path

    def test_codex_queues_once_with_resume_and_acks_on_receipt(self):
        self.event()
        record = os.path.join(self.tmp.name, "args.json")
        binary = self.script("""
            import json, os, sys
            with open(os.environ['RECORD'], 'w') as f: json.dump(sys.argv[1:], f)
            print('Queued message msg-1')
        """)
        aw.CODEX_BIN = binary
        with mock.patch.dict(os.environ, {"RECORD": record}):
            self.configure({"mode": "push", "adapter": "codex", "thread": "thread-1"})
            aw.deliver_push(self.name)
        with open(record) as f:
            args = json.load(f)
        self.assertIn("--resume", args)
        self.assertEqual(aw.ack_cursor(self.name)[0], 1)

    def test_command_receives_stdin_environment_and_private_event_file(self):
        self.event()
        record = os.path.join(self.tmp.name, "command.json")
        command = self.script("""
            import json, os, stat, sys
            event_path = os.environ['AW_EVENTS_FILE']
            data = json.load(open(event_path))
            result = {'stdin': sys.stdin.read(), 'set': os.environ['AW_SET'],
                      'first': os.environ['AW_SEQ_FIRST'], 'last': os.environ['AW_SEQ_LAST'],
                      'events': data, 'mode': stat.S_IMODE(os.stat(event_path).st_mode)}
            json.dump(result, open(os.environ['RECORD'], 'w'))
        """)
        with mock.patch.dict(os.environ, {"RECORD": record}):
            self.configure({"mode": "push", "adapter": "command", "argv": [sys.executable, command]})
            aw.deliver_push(self.name)
        with open(record) as f:
            result = json.load(f)
        self.assertEqual((result["set"], result["first"], result["last"]), ("demo", "1", "1"))
        self.assertEqual(result["mode"], 0o600)
        self.assertEqual(result["events"][0]["seq"], 1)
        self.assertIn("[aw] set demo #1–#1", result["stdin"])
        self.assertEqual(aw.ack_cursor(self.name)[0], 1)
        self.assertFalse(os.path.exists(os.path.join(self.directory, "outbox", "events.json")))

    def test_retry_is_persisted_without_advancing_cursor(self):
        self.event()
        command = self.script("""
            import sys
            print('try later', file=sys.stderr)
            sys.exit(75)
        """)
        self.configure({"mode": "push", "adapter": "command", "argv": [sys.executable, command]})
        aw.deliver_push(self.name)
        state = aw.delivery_state(self.name)
        self.assertEqual(aw.ack_cursor(self.name)[0], 0)
        self.assertEqual(state["attempts"], 1)
        self.assertGreater(state["next_try"], time.time())
        self.assertEqual(state["last_error"], "try later")

    def test_fatal_command_pauses_and_preserves_events(self):
        self.event()
        command = self.script("import sys\nsys.exit(2)\n")
        self.configure({"mode": "push", "adapter": "command", "argv": [sys.executable, command]})
        aw.deliver_push(self.name)
        self.assertTrue(aw.delivery_state(self.name)["paused"])
        self.assertEqual(aw.ack_cursor(self.name)[0], 0)

    def test_deliver_switch_records_host_and_resume_clears_pause(self):
        with contextlib.redirect_stdout(io.StringIO()):
            aw._main(["deliver", "--set", "demo", "codex", "thread-2"])
        delivery = aw.delivery_for("demo")
        self.assertEqual(delivery["adapter"], "codex")
        self.assertEqual(delivery["host"], aw.socket.gethostname())
        with open(os.path.join(self.directory, "delivery_state.json"), "w") as f:
            json.dump({"paused": True, "attempts": 1}, f)
        aw._main(["deliver", "--set", "demo", "--resume-push"])
        self.assertFalse(aw.delivery_state("demo")["paused"])

    def test_delivery_switch_waits_for_inflight_command_and_does_not_replay(self):
        self.event()
        started = os.path.join(self.tmp.name, "started")
        command = self.script("""
            import os, time
            open(os.environ['STARTED'], 'w').close()
            time.sleep(0.25)
        """)
        with mock.patch.dict(os.environ, {"STARTED": started}):
            self.configure({"mode": "push", "adapter": "command", "argv": [sys.executable, command]})
            worker = threading.Thread(target=aw.deliver_push, args=(self.name,))
            worker.start()
            deadline = time.time() + 3
            while not os.path.exists(started) and time.time() < deadline:
                time.sleep(0.01)
            begin = time.time()
            with contextlib.redirect_stdout(io.StringIO()):
                aw._main(["deliver", "--set", "demo", "codex", "thread-next"])
            elapsed = time.time() - begin
            worker.join()
        self.assertGreaterEqual(elapsed, 0.15)
        self.assertEqual(aw.ack_cursor(self.name)[0], 1)
        self.assertEqual(aw.delivery_for(self.name)["thread"], "thread-next")

    def test_push_scheduler_runs_while_probe_loop_is_blocked(self):
        self.event()
        self.configure({"mode": "push", "adapter": "codex", "thread": "thread-3"})
        with open(os.path.join(self.directory, "targets"), "w") as f:
            f.write("slurm:99\n")
        entered, release, delivered = threading.Event(), threading.Event(), threading.Event()
        daemon = aw.Daemon()

        def blocked_probe(_):
            entered.set()
            release.wait(3)
            return {"slurm": {"99": {"src": "none"}}, "files": {}}

        with mock.patch.object(aw, "probe_local", blocked_probe), \
                mock.patch.object(aw, "deliver_push", lambda name: delivered.set()):
            polling = threading.Thread(target=daemon.poll)
            polling.start()
            self.assertTrue(entered.wait(2))
            with mock.patch.object(aw.time, "sleep", side_effect=lambda _: setattr(daemon, "stop", True)):
                daemon.push_scheduler()
            self.assertTrue(delivered.wait(2))
            release.set()
            polling.join(3)
        self.assertFalse(polling.is_alive())

    def test_codex_known_thread_errors_are_fatal_and_other_errors_retry(self):
        delivery = {"thread": "thread-1"}
        batch = {"text": "notice"}
        for text in (
            "failed to read thread: invalid thread-store request: no rollout found for thread id X",
            "session X is archived. Run codex unarchive X first.",
        ):
            with mock.patch.object(aw.subprocess, "run", return_value=SimpleNamespace(
                    returncode=1, stdout="", stderr=text)):
                self.assertEqual(aw.deliver_codex(delivery, batch)[0], "fatal")
        with mock.patch.object(aw.subprocess, "run", return_value=SimpleNamespace(
                returncode=1, stdout="", stderr="invalid thread format")):
            self.assertEqual(aw.deliver_codex(delivery, batch)[0], "retry")


if __name__ == "__main__":
    unittest.main()
