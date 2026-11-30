"""Import paths, notebook loading and the Hypothesis seed for the polaris subproject's tests.

The polaris notebooks share file names with the starrocks ones (bronze_ingestion.py, ...),
so they are loaded by path under unique module names instead of from sys.path.
"""

import importlib.util
import os
import sys
from pathlib import Path

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SUBPROJECT = REPOSITORY_ROOT / "notebooks" / "workload" / "polaris"
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))
HYPOTHESIS_SEED = int(os.environ.get("HYPOTHESIS_SEED", "0"))


def load_notebook(relative: str):
    """A polaris notebook (``bronze/bronze_ingestion.py``) as module ``polaris_<name>``."""
    path = SUBPROJECT / relative
    name = "polaris_" + path.stem
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session", autouse=True)
def report_hypothesis_seed():
    """Print the fixed or configured Hypothesis seed in pytest's captured output (PBT-08)."""
    print(f"Hypothesis reproducibility seed: {HYPOTHESIS_SEED}")
