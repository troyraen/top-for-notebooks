import shutil
import sys
import tempfile
import unittest
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(__file__).resolve().parent / "data"
SAMPLE_LOG = "jupyter-raen.top.log"
TAGS_LOG = "top-tags.log"

sys.path.insert(0, str(REPO_DIR))
import top  # noqa: E402


class TestTop(unittest.TestCase):
    def setUp(self):
        self.tmpdir = Path(tempfile.mkdtemp())
        shutil.copy(DATA_DIR / SAMPLE_LOG, self.tmpdir / SAMPLE_LOG)
        shutil.copy(DATA_DIR / TAGS_LOG, self.tmpdir / TAGS_LOG)

    def tearDown(self):
        shutil.rmtree(self.tmpdir)


if __name__ == "__main__":
    unittest.main()
