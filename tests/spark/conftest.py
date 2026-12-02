"""Real-Spark tests of the silver DataFrame code (``scripts/verify/spark-tests.sh`` runs them in the
Spark runtime image). Skipped where PySpark isn't installed (local venv, CI)."""

import importlib.util
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

ROOT = Path(__file__).resolve().parents[2]
for path in (ROOT, ROOT / "tests" / "lineage"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))


def load_notebook(project: str, relative: str):
    """A notebook as module ``spark_<project>_<name>`` (several subprojects share file names)."""
    path = ROOT / "notebooks" / "workload" / project / relative
    name = f"spark_{project}_{path.stem}"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    from notebooks.common.job_runtime import ship_package

    session = (
        SparkSession.builder.master("local[1]")
        .appName("silver-spark-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    ship_package(session)
    yield session
    session.stop()
