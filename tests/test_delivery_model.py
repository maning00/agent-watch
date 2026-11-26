import json
import contextlib
import io
import os
import tempfile
import unittest
from unittest import mock

os.environ['AW_CONFIG'] = os.devnull
os.environ['AW_DATA'] = os.path.join(tempfile.gettempdir(), 'aw-test-import-%d' % os.getpid())
import aw


class DeliveryModelTest(unittest.TestCase):
    def setUp(self):
        self.old_umask = os.umask(0o077)
        self.tmp = tempfile.TemporaryDirectory()
        self.old_data, self.old_sets = aw.DATA, aw.SETS
        aw.DATA = self.tmp.name
        aw.SETS = os.path.join(aw.DATA, "sets")
        os.makedirs(os.path.join(aw.SETS, "demo"), mode=0o700)
        os.chmod(aw.SETS, 0o700)

    def tearDown(self):
        os.umask(self.old_umask)
        aw.DATA, aw.SETS = self.old_data, self.old_sets
        self.tmp.cleanup()

    def test_plan_waits_for_non_info_event_then_includes_all(self):
        batch = [
            {"seq": 1, "ts": 1, "cls": "info"},
            {"seq": 2, "ts": 10, "cls": "normal"},
        ]
        self.assertIsNone(aw.plan(batch, 10))
        self.assertEqual(aw.plan(batch, 10 + aw.SETTLE["normal"]), batch)

    def test_legacy_owner_is_read_as_claude_delivery(self):
        with open(os.path.join(aw.SETS, "demo", "owner"), "w") as f:
            f.write("session-123\n")
        self.assertEqual(aw.delivery_for("demo"), {
            "mode": "pull", "agent": "claude", "session": "session-123"})

    def test_session_detection_and_set_name_validation(self):
        with mock.patch.dict(os.environ, {"CODEX_THREAD_ID": "thread-123"}, clear=True):
            identity = aw.current_identity()
            self.assertEqual(identity, {"agent": "codex", "id": "thread-123"})
            delivery = aw.initial_delivery(identity)
            self.assertTrue(aw.delivery_belongs(delivery, identity))
            self.assertFalse(aw.delivery_belongs(delivery, {"agent": "claude", "id": "other"}))
        for name in (".", "..", ".hidden", "x/y", "x" * 65):
            with self.assertRaises(ValueError):
                aw.validate_set(name)
        self.assertEqual(aw.validate_set("build_1.test"), "build_1.test")

    def test_summary_has_utf8_byte_limit_and_preserves_sequence_heading(self):
        events = [{"seq": i, "ts": 1, "type": "ERROR", "cls": "urgent", "name": "任务",
                   "key": "file:x", "msg": "界" * 900} for i in range(1, 8)]
        summary = aw.render_batch("demo", events)
        self.assertLessEqual(len(summary.encode("utf-8")), 4096)
        self.assertTrue(summary.startswith("[aw] set demo #1–#7"))
        self.assertIn("more (aw log)", summary)

    def test_wait_footer_is_agent_neutral(self):
        footer = aw.digest([], [], 0, 'wait')
        self.assertIn('re-run: %s wait' % os.path.realpath(aw.__file__), footer)
        self.assertNotIn('Bash', footer)

    def test_codex_adopt_and_target_edits_use_identity_and_delivery_lock(self):
        lock_calls = []

        class FakeLock:
            def __enter__(self):
                lock_calls.append("set-demo")

            def __exit__(self, *_):
                return False

        with mock.patch.dict(os.environ, {"CODEX_THREAD_ID": "thread-123", "AW_CONFIG": os.devnull}, clear=True), \
                mock.patch.object(aw, "locked", side_effect=lambda name: FakeLock()), \
                mock.patch.object(aw, "ensure_daemon", return_value=False), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(aw._main(["adopt", "--set", "demo"]), 0)
            self.assertEqual(aw.delivery_for("demo"), {
                "mode": "push", "adapter": "codex", "thread": "thread-123",
                "host": aw.socket.gethostname()})
            self.assertEqual(aw._main(["add", "--set", "demo", "pid:21"]), 0)
        self.assertEqual(lock_calls, ["set-demo", "set-demo"])
        with mock.patch.dict(os.environ, {"CLAUDE_CODE_SESSION_ID": "other-session"}, clear=True), \
                mock.patch.object(aw, "ensure_daemon", return_value=False), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(aw._main(["rm", "--set", "demo", "pid:21"]), 1)


if __name__ == "__main__":
    unittest.main()
