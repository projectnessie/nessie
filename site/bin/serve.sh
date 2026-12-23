#!/usr/bin/env bash

set -e

source "$(dirname $0)"/setup_env.sh

uv run --locked bin/collect_spark_packages.py > iceberg_nessie_spark_versions.json

uv run --locked mkdocs serve --watch .
