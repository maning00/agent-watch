import json
import os
import sys
import tempfile
import textwrap
import unittest
from unittest import mock

os.environ['AW_CONFIG'] = os.devnull
os.environ['AW_DATA'] = os.path.join(tempfile.gettempdir(), 'aw-test-import-%d' % os.getpid())
import aw


class ProbeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old_path = os.environ.get("PATH", "")

    def tearDown(self):
        os.environ["PATH"] = self.old_path
        self.tmp.cleanup()

    def executable(self, name, body):
        path = os.path.join(self.tmp.name, name)
        with open(path, "w") as f:
            f.write("#!%s\n" % sys.executable)
            f.write(textwrap.dedent(body))
        os.chmod(path, 0o700)
        return path

    def test_slurm_probe_uses_fake_scontrol_and_sacct(self):
        scontrol = self.executable("scontrol", """
            import sys
            print('JobId=71 JobState=RUNNING NodeList=node-a')
        """)
        sacct = self.executable("sacct", """
            print('COMPLETED|0:0|2026-01-01|node-a')
        """)
        result = aw.probe_local({"slurm": ["71"], "files": [], "scontrol": scontrol, "sacct": sacct})
        self.assertEqual(result["slurm"]["71"]["JobState"], "RUNNING")

    def test_sacct_fallback_and_remote_ssh_use_fakes(self):
        scontrol = self.executable("scontrol", """
            import sys
            print('Invalid job id specified', file=sys.stderr)
            sys.exit(1)
        """)
        sacct = self.executable("sacct", """
            print('COMPLETED|0:0|2026-01-01|node-a')
        """)
        local = aw.probe_local({"slurm": ["72"], "files": [], "scontrol": scontrol, "sacct": sacct})
        self.assertEqual(local["slurm"]["72"]["src"], "sacct")
        ssh = self.executable("ssh", """
            import os, sys
            os.execvp(sys.executable, [sys.executable, '-'])
        """)
        with mock.patch.object(aw, "SSH", [ssh]):
            remote, error = aw.probe_remote("host-alias", {
                "slurm": ["72"], "files": [], "scontrol": scontrol, "sacct": sacct})
        self.assertIsNone(error)
        self.assertEqual(remote["slurm"]["72"]["src"], "sacct")

    def test_docker_probe_uses_fake_docker_from_path(self):
        docker = self.executable("docker", """
            import json
            print(json.dumps([{'State': {'Status': 'running', 'ExitCode': 0,
                                         'OOMKilled': False, 'StartedAt': 'now'},
                              'RestartCount': 0}]))
        """)
        with mock.patch.dict(os.environ, {"PATH": self.tmp.name + os.pathsep + self.old_path}):
            result = aw.probe_docker("fake-container", None, 0, {})
        self.assertEqual(result["Status"], "running")


if __name__ == "__main__":
    unittest.main()
