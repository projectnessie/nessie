#  Copyright (C) 2026 Dremio
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""Provide the Spark package macros for the MkDocs integration guides.

mkdocs-macros-plugin loads this module, see `plugins.macros.module_name` in `mkdocs.yml`.
`bin/collect_spark_packages.py` generates the Spark packages, see `bin/build.sh`.
"""

import json
from pathlib import Path
from typing import TypedDict

from mkdocs_macros.plugin import MacrosPlugin


class SparkPackages(TypedDict):
    """The Iceberg runtime and the matching Nessie extensions for one Spark, Scala and Iceberg version."""

    spark: str
    scala: str
    iceberg: str
    nessie_client: str
    extension: str | None


class IcebergChoice(TypedDict):
    """The Spark packages for each Scala version of one Spark and Iceberg version."""

    iceberg: str
    packages: list[SparkPackages]


class SparkChoice(TypedDict):
    """The Iceberg choices of one Spark version, newest Iceberg first."""

    spark: str
    icebergs: list[IcebergChoice]


class Artifact(TypedDict):
    """A Maven artifact in the form that `spark.jars.packages` takes, and the URL of its jar."""

    spark_jar_package: str
    jar_url: str


def artifact(group: str, name: str, version: str) -> Artifact:
    """Return a Maven artifact on Maven Central."""
    root = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{name}"
    return Artifact(spark_jar_package=f"{group}:{name}:{version}", jar_url=f"{root}/{version}/{name}-{version}.jar")


def define_env(env: MacrosPlugin) -> None:
    """Define the macros, called by mkdocs-macros-plugin."""
    all_packages: list[SparkPackages] = json.loads(Path("iceberg_nessie_spark_versions.json").read_text())
    packages = [row for row in all_packages if row["extension"]]

    def spark_choices() -> list[SparkChoice]:
        """Return the Spark packages that have Nessie extensions, in the order of the Spark build matrix."""
        choices: dict[str, dict[str, list[SparkPackages]]] = {}
        for row in packages:
            choices.setdefault(row["spark"], {}).setdefault(row["iceberg"], []).append(row)
        return [
            SparkChoice(
                spark=spark,
                icebergs=[IcebergChoice(iceberg=iceberg, packages=rows) for iceberg, rows in icebergs.items()],
            )
            for spark, icebergs in choices.items()
        ]

    def newest_spark_packages() -> list[SparkPackages]:
        """Return the Spark packages of the newest Iceberg release for each Spark and Scala version."""
        newest: dict[tuple[str, str], SparkPackages] = {}
        for row in packages:
            newest.setdefault((row["spark"], row["scala"]), row)
        return list(newest.values())

    def example_packages() -> SparkPackages:
        """Return the Spark packages for the examples: the newest Spark and Iceberg versions."""
        return packages[0]

    def iceberg_spark_runtime(row: SparkPackages) -> Artifact:
        """Return the Iceberg Spark runtime of the Spark packages."""
        return artifact("org.apache.iceberg", f"iceberg-spark-runtime-{row['spark']}_{row['scala']}", row["iceberg"])

    def nessie_spark_extensions(row: SparkPackages) -> Artifact:
        """Return the Nessie Spark extensions of the Spark packages."""
        extension = row["extension"]
        if extension is None:
            msg = f"No Nessie Spark extensions for {row}"
            raise ValueError(msg)
        return artifact(
            "org.projectnessie.nessie-integrations",
            f"nessie-spark-extensions-{row['spark']}_{row['scala']}",
            extension,
        )

    for macro in (
        spark_choices,
        newest_spark_packages,
        example_packages,
        iceberg_spark_runtime,
        nessie_spark_extensions,
    ):
        env.macro(macro)
