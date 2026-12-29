/*
 * Copyright (C) 2026 Dremio
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.projectnessie.gc.contents.jdbc;

import static org.projectnessie.gc.contents.jdbc.ITPostgresPersistenceSpi.dockerImage;

import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.projectnessie.gc.contents.spi.PersistenceSpi;
import org.projectnessie.gc.files.FileReference;
import org.projectnessie.storage.uri.StorageUri;
import org.testcontainers.mssqlserver.MSSQLServerContainer;

public class ITMssqlPersistenceSpi extends AbstractJdbcPersistenceSpi {

  private static MSSQLServerContainer container;

  @BeforeAll
  static void createDataSource() throws Exception {
    container =
        new MSSQLServerContainer(
                dockerImage("mssql").asCompatibleSubstituteFor("mcr.microsoft.com/mssql/server"))
            .acceptLicense();
    container.start();
    initDataSource(container.getJdbcUrl(), container.getUsername(), container.getPassword());
  }

  @AfterAll
  static void stopContainer() {
    if (container != null) {
      container.stop();
    }
  }

  @Test
  void overLengthValueFailsInsteadOfBeingTruncated() {
    PersistenceSpi spi = createPersistenceSpi();
    UUID liveSetId = UUID.randomUUID();

    soft.assertThatThrownBy(
            () -> spi.addFileDeletions(liveSetId, Stream.of(file("data/" + "x".repeat(300)))))
        .hasStackTraceContaining("would be truncated");
    try (Stream<FileReference> files = spi.fetchFileDeletions(liveSetId)) {
      soft.assertThat(files).isEmpty();
    }
  }

  @Test
  void pathsAreCaseSensitiveAndKeepNonLatinCharacters() {
    PersistenceSpi spi = createPersistenceSpi();
    UUID liveSetId = UUID.randomUUID();
    FileReference upper = file("data/A.parquet");
    FileReference lower = file("data/a.parquet");
    FileReference nonLatin = file("data/\u65e5\u672c.parquet");

    soft.assertThat(spi.addFileDeletions(liveSetId, Stream.of(upper, lower, nonLatin)))
        .isEqualTo(3L);
    try (Stream<FileReference> files = spi.fetchFileDeletions(liveSetId)) {
      soft.assertThat(files).containsExactlyInAnyOrder(upper, lower, nonLatin);
    }
  }

  private static FileReference file(String path) {
    return FileReference.of(StorageUri.of(path), StorageUri.of("s3://bucket/"), 1L);
  }
}
