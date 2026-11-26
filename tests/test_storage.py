import json
import fcntl
import os
import socket
import tempfile
import threading
import unittest
from unittest import mock

os.environ['AW_CONFIG'] = os.devnull
os.environ['AW_DATA'] = os.path.join(tempfile.gettempdir(), 'aw-test-import-%d' % os.getpid())
import aw


class StorageTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old_data, self.old_sets = aw.DATA, aw.SETS
        aw.DATA = self.tmp.name
        aw.SETS = os.path.join(aw.DATA, "sets")
        self.path = os.path.join(aw.SETS, "demo")
        os.makedirs(self.path)

    def tearDown(self):
        aw.DATA, aw.SETS = self.old_data, self.old_sets
        self.tmp.cleanup()

    def test_sequence_recovers_from_log_after_state_write_crash(self):
        events = [{"seq": 1}, {"seq": 4}]
        with open(os.path.join(self.path, "events.log"), "w") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")
        with open(os.path.join(self.path, "state.json"), "w") as f:
            json.dump({"seq": 2}, f)
        self.assertEqual(aw.SetState("demo").st["seq"], 4)

    def test_sequence_recovery_reads_only_a_tail_and_uses_complete_rows(self):
        path = os.path.join(self.path, "events.log")
        with open(path, "wb") as f:
            f.write((b'{"seq":99}\n' * 12000))
            f.write(b'{"seq":12345}\n')
            f.write(b'{"seq":')
        self.assertEqual(aw.SetState("demo").st["seq"], 12345)

    def test_cursor_reads_only_complete_appended_lines_and_recovers_truncation(self):
        path = os.path.join(self.path, "events.log")
        rows = [json.dumps({"seq": i}) + "\n" for i in (1, 2, 3)]
        with open(path, "w") as f:
            f.writelines(rows)
        first = aw.load_events("demo", (0, 0))
        ack = first[0]["_offset"]
        with open(path, "a") as f:
            f.write('{"seq":4}')
        self.assertEqual([e["seq"] for e in aw.load_events("demo", (1, ack))], [2, 3])
        with open(path, "w") as f:
            f.write(rows[0])
        self.assertEqual(aw.load_events("demo", (1, ack + 100)), [])

    def test_data_directory_is_bound_to_first_host(self):
        aw.ensure_data_host()
        with open(os.path.join(aw.DATA, "host")) as f:
            self.assertEqual(f.read().strip(), socket.gethostname())
        with open(os.path.join(aw.DATA, "host"), "w") as f:
            f.write("other-host\n")
        with self.assertRaisesRegex(RuntimeError, "belongs to host"):
            aw.ensure_data_host()

    def test_concurrent_first_host_registration_publishes_complete_host(self):
        barrier = threading.Barrier(6)
        results = []

        def register():
            barrier.wait()
            results.append(aw.ensure_data_host())

        threads = [threading.Thread(target=register) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(results, [socket.gethostname()] * 6)

    def test_lock_key_collapses_symlink_aliases(self):
        alias = os.path.join(self.tmp.name, "alias")
        os.symlink(aw.DATA, alias)
        try:
            real = aw.lock_path("set-demo")
            aw.DATA = alias
            self.assertEqual(aw.lock_path("set-demo"), real)
        finally:
            aw.DATA = self.tmp.name

    def test_poll_isolates_incomplete_final_event_line(self):
        with open(os.path.join(self.path, "targets"), "w"):
            pass
        log = os.path.join(self.path, "events.log")
        with open(log, "wb") as f:
            f.write(b'{"seq":7}')
        aw.Daemon().poll()
        with open(log, "rb") as f:
            contents = f.read()
        self.assertTrue(contents.endswith(b"\n"))
        self.assertEqual(aw.SetState("demo").st["seq"], 8)

    def test_daemon_liveness_uses_the_lock_not_heartbeat_age(self):
        aw.ensure_data_host()
        with open(aw.lock_path("daemon"), "a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertTrue(aw.daemon_alive()[0])
        self.assertFalse(aw.daemon_alive()[0])
        with mock.patch.object(aw.subprocess, "Popen") as spawn:
            self.assertTrue(aw.ensure_daemon())
        spawn.assert_called_once()
        spawn.call_args.kwargs['stdout'].close()


if __name__ == "__main__":
    unittest.main()
