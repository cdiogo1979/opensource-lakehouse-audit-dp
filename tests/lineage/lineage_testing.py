"""Notebook loading for the lineage subproject's tests.

The lineage notebooks share file names with the other subprojects' ones
(``bronze_ingestion.py``, ...), so they are loaded by path under unique module names. This
helper has its own module name: ``from conftest import ...`` would resolve to whichever
subproject's ``conftest`` was imported first.
"""

import importlib.util
import sys
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SUBPROJECT = REPOSITORY_ROOT / "notebooks" / "workload" / "lineage"
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))


def load_notebook(relative: str):
    """An lineage notebook (``bronze/bronze_ingestion.py``) as module ``lineage_<name>``."""
    path = SUBPROJECT / relative
    name = "lineage_" + path.stem
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module
