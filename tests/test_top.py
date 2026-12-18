import shutil
import sys
import tempfile
import unittest
from pathlib import Path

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


if __name__ == "__main__":
    unittest.main()
