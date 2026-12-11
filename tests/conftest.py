import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from fixtures import make_universe  # noqa: E402

from wb_gen.config import GenConfig  # noqa: E402


@pytest.fixture
def universe():
    return make_universe()


@pytest.fixture
def cfg(tmp_path):
    return GenConfig(run_id="test_run", seed=42, size="small", source_root=str(tmp_path / "source_files"))
