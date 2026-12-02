#!/usr/bin/env bash
set -euo pipefail

# Run tests/spark (the silver jobs' DataFrame code on real Spark) in the platform's Spark runtime
# image, which holds PySpark, Java and the workload Python environment the local venv lacks. Test
# tools go to a throwaway folder in the container; the repository is mounted read-only.
cd "$(dirname "$0")/../.."
image="${LAKEHOUSE_SPARK_IMAGE:-local/lakehouse-spark-runtime:3.5.9_1.10.2}"
docker run --rm -v "$PWD:/src:ro" -w /src -e PYTHONDONTWRITEBYTECODE=1 -e HOME=/tmp --entrypoint sh "$image" -c '
  /opt/lakehouse/venv/bin/pip install --quiet --disable-pip-version-check --target /tmp/deps pytest hypothesis >/dev/null &&
  PYTHONPATH="/tmp/deps:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*-src.zip):/src" /opt/lakehouse/venv/bin/python -m pytest -q -p no:cacheprovider tests/spark "$@"' sh "$@"
