import os
import tempfile
import unittest

os.environ['AW_CONFIG'] = os.devnull
os.environ['AW_DATA'] = os.path.join(tempfile.gettempdir(), 'aw-test-import-%d' % os.getpid())
import aw


class TargetTest(unittest.TestCase):
    def parse(self, line):
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write(line + "\n")
            path = f.name
        try:
            return aw.parse_targets(path)
        finally:
            os.unlink(path)

    def test_local_slurm_and_generic_host_alias(self):
        aw.HOSTS["cluster"] = "me@login.example.org"
        try:
            local, errors = self.parse("slurm:123 name=local")
            remote, remote_errors = self.parse("cluster:456 log=/tmp/run.log")
        finally:
            del aw.HOSTS["cluster"]
        self.assertFalse(errors)
        self.assertFalse(remote_errors)
        self.assertEqual(local[0]["kind"], "slurm")
        self.assertEqual(local[0]["host"], "local")
        self.assertEqual(remote[0]["kind"], "slurm")
        self.assertEqual(remote[0]["host"], "cluster")

    def test_error_presets_and_removed_site_specific_kinds(self):
        targets, errors = self.parse("pid:42 preset=gpu")
        self.assertFalse(errors)
        self.assertRegex("ECC error", targets[0]["re"]["err"])
        _, errors = self.parse("queue:42")
        self.assertTrue(errors)


if __name__ == "__main__":
    unittest.main()
