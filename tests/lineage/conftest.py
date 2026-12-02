"""Import paths and the Hypothesis seed for the lineage subproject's tests (notebook loading: ``lineage_testing``)."""

import os
import sys
from pathlib import Path

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
for path in (REPOSITORY_ROOT, Path(__file__).resolve().parent):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
HYPOTHESIS_SEED = int(os.environ.get("HYPOTHESIS_SEED", "0"))


@pytest.fixture(scope="session", autouse=True)
def report_lineage_hypothesis_seed():
    """Print the fixed or configured Hypothesis seed in pytest's captured output (PBT-08)."""
    print(f"Hypothesis reproducibility seed: {HYPOTHESIS_SEED}")
