import os
import shutil
import stat
import subprocess
import tempfile
import unittest

os.environ['AW_CONFIG'] = os.devnull
os.environ['AW_DATA'] = os.path.join(tempfile.gettempdir(), 'aw-test-import-%d' % os.getpid())
import aw


class BasicsTest(unittest.TestCase):
    def test_parse_duration(self):
        self.assertEqual(aw.parse_dur("2h"), 7200)
        self.assertEqual(aw.parse_dur("1.5m"), 90)

    def test_generic_error_patterns(self):
        for text in ("Traceback (most recent call last)", "Out of memory", "FAILED"):
            self.assertRegex(text, aw.DEFAULT_ERR)
        self.assertNotRegex("scheduler-specific phrase", aw.DEFAULT_ERR)

    def test_executable_copy_runs_with_shebang_first(self):
        with tempfile.TemporaryDirectory() as tmp:
            executable = os.path.join(tmp, "aw")
            shutil.copyfile(aw.__file__, executable)
            os.chmod(executable, stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR)
            result = subprocess.run([executable, "--help"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("agent watch", result.stdout)


if __name__ == "__main__":
    unittest.main()
