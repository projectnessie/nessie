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
"""Collect the Spark packages for the site guides from the build matrix and Maven Central.

The Iceberg Spark runtime and the Nessie Spark extensions both bundle the Nessie client. Each Iceberg release is
paired with the newest Nessie release whose Spark extensions bundle the same Nessie client version.
"""

import json
import os
import re
import sys
from functools import cache
from http import HTTPStatus
from pathlib import Path
from typing import TypedDict
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from defusedxml import ElementTree

CENTRAL = "https://repo.maven.apache.org/maven2"
ICEBERG = "org.apache.iceberg"
NESSIE = "org.projectnessie.nessie-integrations"
NESSIE_RELEASE_VERSIONS = "https://raw.githubusercontent.com/projectnessie/nessie/nessie-{}/gradle/libs.versions.toml"
OLDEST_ICEBERG = (1, 4, 0)
POM = {"pom": "http://maven.apache.org/POM/4.0.0"}
RELEASE = re.compile(r"\d+\.\d+\.\d+")


class SparkPackages(TypedDict):
    """The Iceberg runtime and the matching Nessie extensions for one Spark, Scala and Iceberg version."""

    spark: str
    scala: str
    iceberg: str
    nessie_client: str
    extension: str | None


def fetch(url: str) -> bytes | None:
    """Return the content of an HTTPS URL, or None if it does not exist."""
    if not url.startswith("https://"):
        msg = f"Not an HTTPS URL: {url}"
        raise ValueError(msg)
    headers = {}
    token = os.environ.get("GITHUB_TOKEN")
    if token and url.startswith("https://raw.githubusercontent.com/"):
        # Unauthenticated GitHub requests are rate limited per IP, which shared CI runners hit often.
        headers["Authorization"] = f"Bearer {token}"
    try:
        # The scheme is checked above
        with urlopen(Request(url, headers=headers), timeout=30) as response:  # noqa: S310
            return response.read()
    except HTTPError as error:
        if error.code == HTTPStatus.NOT_FOUND:
            return None
        raise


def published(group: str, artifact: str) -> set[str]:
    """Return the released versions of a Maven artifact, or an empty set if it does not exist."""
    url = f"{CENTRAL}/{group.replace('.', '/')}/{artifact}/maven-metadata.xml"
    content = fetch(url)
    if content is None:
        return set()
    versions = {entry.text for entry in ElementTree.fromstring(content).iterfind("./versioning/versions/version")}
    return {version for version in versions if version and RELEASE.fullmatch(version)}


@cache
def iceberg_client(iceberg: str) -> str:
    """Return the Nessie client version that an Iceberg release uses."""
    url = f"{CENTRAL}/org/apache/iceberg/iceberg-nessie/{iceberg}/iceberg-nessie-{iceberg}.pom"
    content = fetch(url)
    if content is None:
        msg = f"No iceberg-nessie POM for Iceberg {iceberg}"
        raise ValueError(msg)
    for dependency in ElementTree.fromstring(content).iterfind(".//pom:dependency", POM):
        version = dependency.findtext("pom:version", namespaces=POM)
        if dependency.findtext("pom:artifactId", namespaces=POM) == "nessie-client" and version:
            return version
    msg = f"No nessie-client dependency in the iceberg-nessie POM of Iceberg {iceberg}"
    raise ValueError(msg)


@cache
def bundled_client(nessie: str) -> str | None:
    """Return the Nessie client version that the Spark extensions of a Nessie release bundle."""
    content = fetch(NESSIE_RELEASE_VERSIONS.format(nessie))
    if content is None:
        return None
    match = re.search(r'^nessieClientVersion\s*=\s*"([^"]+)"', content.decode(), re.MULTILINE)
    return match.group(1) if match else None


def release_number(version: str) -> tuple[int, ...]:
    """Return a release version as a tuple of numbers, for comparisons."""
    return tuple(int(part) for part in version.split("."))


def newest_extension_per_client(extensions: set[str]) -> dict[str, str]:
    """Return the newest Nessie Spark extensions release for each bundled Nessie client version."""
    newest: dict[str, str] = {}
    for extension in extensions:
        client = bundled_client(extension)
        if client and release_number(extension) > release_number(newest.get(client, "0")):
            newest[client] = extension
    return newest


def collect(properties: dict[str, str]) -> list[SparkPackages]:
    """Return the Spark packages for each Spark and Scala version of the build matrix, newest Iceberg first."""
    rows: list[SparkPackages] = []
    for spark in properties["sparkVersions"].split(","):
        for scala in properties[f"sparkVersion-{spark}-scalaVersions"].split(","):
            suffix = f"{spark}_{scala}"
            runtimes = sorted(
                (
                    iceberg
                    for iceberg in published(ICEBERG, f"iceberg-spark-runtime-{suffix}")
                    if release_number(iceberg) >= OLDEST_ICEBERG
                ),
                key=release_number,
                reverse=True,
            )
            extensions = newest_extension_per_client(published(NESSIE, f"nessie-spark-extensions-{suffix}"))
            rows.extend(
                SparkPackages(
                    spark=spark,
                    scala=scala,
                    iceberg=iceberg,
                    nessie_client=iceberg_client(iceberg),
                    extension=extensions.get(iceberg_client(iceberg)),
                )
                for iceberg in runtimes
            )
            if not any(row["extension"] for row in rows if row["spark"] == spark and row["scala"] == scala):
                print(f"No Nessie Spark extensions for Spark {suffix} match an Iceberg release", file=sys.stderr)
    if not any(row["extension"] for row in rows):
        msg = "No Nessie Spark extensions match an Iceberg release"
        raise ValueError(msg)
    return rows


def main() -> None:
    """Write the Spark packages for the Spark and Scala versions in spark-scala.properties as JSON."""
    matrix = Path(__file__).resolve().parents[2] / "integrations/spark-scala.properties"
    properties = dict(
        line.split("=", 1) for line in matrix.read_text().splitlines() if line.strip() and not line.startswith("#")
    )
    json.dump(collect(properties), sys.stdout, indent=2)


if __name__ == "__main__":
    main()
