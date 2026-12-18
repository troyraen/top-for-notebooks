import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import unittest.mock
from pathlib import Path

import pandas as pd

REPO_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(__file__).resolve().parent / "data"
TOP_LOG = "jupyter-raen.top.log"
TAGS_LOG = "top-tags.log"

sys.path.insert(0, str(REPO_DIR))
import top  # noqa: E402


class TestTop(unittest.TestCase):
    def setUp(self):
        self.tmpdir = Path(tempfile.mkdtemp())
        shutil.copy(DATA_DIR / TOP_LOG, self.tmpdir / TOP_LOG)
        shutil.copy(DATA_DIR / TAGS_LOG, self.tmpdir / TAGS_LOG)
        os.environ["TOPLOGS_DIR"] = str(self.tmpdir.parent)
        top.DLOGS = self.tmpdir.parent

    def tearDown(self):
        shutil.rmtree(self.tmpdir)

    def test_monitor_top_writes_utc_dates(self):
        env = {**os.environ, "TOPLOGS_DIR": str(self.tmpdir), "TZ": "America/Los_Angeles"}
        proc = subprocess.Popen(
            ["bash", str(REPO_DIR / "monitor-top.sh"), "-r", "run", "-f", "test.top.log", "-s", "60"],
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(1)
        proc.terminate()
        proc.wait()
        proc.stdin.close()
        lines = (self.tmpdir / "run" / "test.top.log").read_text().splitlines()
        self.assertTrue(lines[1].endswith(" UTC"), lines[1])

    def test_load_top_output_pid_names(self):
        tl = top.load_top_output(run_id=self.tmpdir.name, pid_names={41: "jupyterhub"})
        self.assertEqual(tl.pid_names[41], "jupyterhub")

    def test_load_top_output_named_pids_only_integer_name(self):
        tl = top.load_top_output(run_id=self.tmpdir.name, pid_names={41: "41"}, named_pids_only=True)
        self.assertIn(41, tl.pids_df.PID.values)
        self.assertNotIn(7, tl.pids_df.PID.values)

    def test_load_top_output_est_dates(self):
        tl = top.load_top_output(run_id=self.tmpdir.name)
        self.assertEqual(tl.summary_df.index.min(), pd.Timestamp("2026-12-16 10:47:17", tz="UTC"))

    def test_load_top_output_missing_run_id(self):
        with unittest.mock.patch.object(top, "DLOGS", self.tmpdir):
            with self.assertRaises(FileNotFoundError):
                top.load_top_output(run_id="missing")


if __name__ == "__main__":
    unittest.main()
