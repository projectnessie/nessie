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

import static org.assertj.core.api.Assertions.assertThat;
import static org.projectnessie.gc.contents.jdbc.JdbcHelper.SQL_SERVER_PK_VIOLATION;
import static org.projectnessie.gc.contents.jdbc.JdbcHelper.SQL_SERVER_PRODUCT_NAME;
import static org.projectnessie.gc.contents.jdbc.JdbcHelper.SQL_SERVER_UNIQUE_INDEX_VIOLATION;
import static org.projectnessie.gc.contents.jdbc.SqlDmlDdl.ADD_CONTENT;
import static org.projectnessie.gc.contents.jdbc.SqlDmlDdl.CREATE_FILE_DELETIONS;
import static org.projectnessie.gc.contents.jdbc.SqlDmlDdl.CREATE_LIVE_SETS;
import static org.projectnessie.gc.contents.jdbc.SqlDmlDdl.INSERT_CONTENT_LOCATION;
import static org.projectnessie.gc.contents.jdbc.SqlDmlDdl.INSERT_FILE_DELETIONS;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;

public class TestSqlServerDialect {

  @Test
  void liveSetTimestampsUseDatetime2() {
    String ddl = JdbcHelper.adaptCreateTableDdl(CREATE_LIVE_SETS, SQL_SERVER_PRODUCT_NAME);
    assertThat(ddl).doesNotContain("TIMESTAMP");
    assertThat(ddl).contains("identify_started DATETIME2");
    assertThat(ddl).contains("identify_finished DATETIME2");
    assertThat(ddl).contains("expire_started DATETIME2");
    assertThat(ddl).contains("expire_finished DATETIME2");
  }

  @Test
  void stringColumnsUseBinaryUtf8Collation() {
    String ddl = JdbcHelper.adaptCreateTableDdl(CREATE_FILE_DELETIONS, SQL_SERVER_PRODUCT_NAME);
    assertThat(ddl)
        .contains("base_uri VARCHAR(250) COLLATE Latin1_General_100_BIN2_UTF8")
        .contains("path_uri VARCHAR(250) COLLATE Latin1_General_100_BIN2_UTF8");
    assertThat(JdbcHelper.adaptCreateTableDdl(CREATE_LIVE_SETS, SQL_SERVER_PRODUCT_NAME))
        .contains("error_message NVARCHAR(2000)");
  }

  @Test
  void otherDatabasesGetPlainTypes() {
    assertThat(JdbcHelper.getCreateTableStatements().values())
        .allSatisfy(ddl -> assertThat(ddl).doesNotContain("{", "COLLATE", "DATETIME2", "NVARCHAR"));
    assertThat(JdbcHelper.getCreateTableStatements().get("gc_live_sets"))
        .contains("identify_started TIMESTAMP", "error_message VARCHAR(2000)");
  }

  @Test
  void insertsUseMergeAndKeepPlaceholders() {
    assertMerge(ADD_CONTENT, "gc_live_set_contents", 7);
    assertMerge(INSERT_CONTENT_LOCATION, "gc_live_set_content_locations", 3);
    assertMerge(INSERT_FILE_DELETIONS, "gc_file_deletions", 4);
  }

  @Test
  void duplicateKeyErrorCodesAreConstraintViolations() {
    assertThat(
            JdbcHelper.isIntegrityConstraintViolation(
                new SQLException("pk", "23000", SQL_SERVER_PK_VIOLATION)))
        .isTrue();
    assertThat(
            JdbcHelper.isIntegrityConstraintViolation(
                new SQLException("unique", "23000", SQL_SERVER_UNIQUE_INDEX_VIOLATION)))
        .isTrue();
    assertThat(JdbcHelper.isIntegrityConstraintViolation(new SQLException("other", "HY000", 50000)))
        .isFalse();
  }

  private static void assertMerge(String statement, String table, int placeholders) {
    String sql = JdbcPersistenceSpi.decorateInsertStatement(SQL_SERVER_PRODUCT_NAME, statement);
    assertThat(sql).startsWith("MERGE INTO " + table + " WITH (HOLDLOCK)");
    assertThat(sql).contains("WHEN NOT MATCHED BY TARGET THEN");
    assertThat(sql).doesNotContain("CAST(");
    assertThat(sql.chars().filter(ch -> ch == '?').count()).isEqualTo(placeholders);
  }
}
