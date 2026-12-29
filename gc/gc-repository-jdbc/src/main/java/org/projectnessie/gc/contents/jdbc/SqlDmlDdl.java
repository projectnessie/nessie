/*
 * Copyright (C) 2022 Dremio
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

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.intellij.lang.annotations.Language;

final class SqlDmlDdl {

  private SqlDmlDdl() {}

  static final int ERROR_LENGTH = 2000;

  /** Placeholder for the collation of a string column, empty where the default is fine. */
  static final String COLLATION = "{collation}";

  /** Placeholder for the date-time column type. */
  static final String TIMESTAMP_TYPE = "{timestamp}";

  /** Placeholder for the type of the free-text error message column. */
  static final String ERROR_TYPE = "{errorType}";

  @Language("SQL")
  static final String CREATE_LIVE_SETS =
      """
      CREATE TABLE gc_live_sets (
          live_set_id VARCHAR(40){collation},\s
          set_status VARCHAR(40){collation},\s
          identify_started {timestamp},\s
          identify_finished {timestamp},\s
          expire_started {timestamp},\s
          expire_finished {timestamp},\s
          error_message {errorType}(\
      """
          + ERROR_LENGTH
          + "), \n"
          + "    PRIMARY KEY (live_set_id))";

  @Language("SQL")
  static final String CREATE_LIVE_SET_CONTENTS =
      """
      CREATE TABLE gc_live_set_contents (
          live_set_id VARCHAR(40){collation},\s
          content_id VARCHAR(200){collation},\s
          commit_id VARCHAR(100){collation},\s
          content_key VARCHAR(500){collation},\s
          content_type VARCHAR(40){collation},\s
          metadata_location VARCHAR(1000){collation},\s
          snapshot_id BIGINT,\s
          PRIMARY KEY(live_set_id, content_id, commit_id))\
      """;

  @Language("SQL")
  static final String CREATE_LIVE_SET_LOCATIONS =
      """
      CREATE TABLE gc_live_set_content_locations (
          live_set_id VARCHAR(40){collation},\s
          content_id VARCHAR(200){collation},\s
          base_location VARCHAR(500){collation},\s
          PRIMARY KEY (live_set_id, content_id, base_location))\
      """;

  @Language("SQL")
  static final String CREATE_FILE_DELETIONS =
      """
      CREATE TABLE gc_file_deletions (
          live_set_id VARCHAR(40){collation},\s
          base_uri VARCHAR(250){collation},\s
          path_uri VARCHAR(250){collation},\s
          modification_timestamp BIGINT,\s
          PRIMARY KEY (live_set_id, base_uri, path_uri))\
      """;

  @Language("SQL")
  static final String INSERT_FILE_DELETIONS =
      "INSERT INTO gc_file_deletions \n"
          + "    (live_set_id, base_uri, path_uri, modification_timestamp) VALUES (?, ?, ?, ?)";

  @Language("SQL")
  static final String SELECT_FILE_DELETIONS =
      """
      SELECT base_uri, path_uri, modification_timestamp\s
          FROM gc_file_deletions\s
          WHERE live_set_id = ?\s
          ORDER BY base_uri\
      """;

  @Language("SQL")
  static final String DELETE_FILE_DELETIONS = "DELETE FROM gc_file_deletions WHERE live_set_id = ?";

  @Language("SQL")
  static final String SELECT_LIVE_CONTENT_SET =
      """
      SELECT live_set_id, set_status, identify_started, identify_finished, expire_started, expire_finished, error_message\s
          FROM gc_live_sets\s
          WHERE live_set_id = ?\
      """;

  @Language("SQL")
  static final String SELECT_ALL_LIVE_CONTENT_SETS =
      "SELECT live_set_id, set_status, identify_started, identify_finished, expire_started, expire_finished, error_message \n"
          + "    FROM gc_live_sets";

  @Language("SQL")
  static final String DELETE_LIVE_CONTENTS =
      "DELETE FROM gc_live_set_contents WHERE live_set_id = ?";

  @Language("SQL")
  static final String DELETE_LIVE_CONTENT_SET = "DELETE FROM gc_live_sets WHERE live_set_id = ?";

  @Language("SQL")
  static final String DELETE_LIVE_SET_LOCATIONS =
      "DELETE FROM gc_live_set_content_locations WHERE live_set_id = ?";

  @Language("SQL")
  static final String INSERT_CONTENT_LOCATION =
      "INSERT INTO gc_live_set_content_locations \n"
          + "    (live_set_id, content_id, base_location) VALUES (?, ?, ?)";

  @Language("SQL")
  static final String SELECT_CONTENT_LOCATION =
      """
      SELECT base_location\s
      FROM gc_live_set_content_locations\s
          WHERE live_set_id = ? AND content_id = ?\
      """;

  @Language("SQL")
  static final String SELECT_CONTENT_LOCATION_ALL =
      """
      SELECT base_location\s
      FROM gc_live_set_content_locations\s
          WHERE live_set_id = ?\
      """;

  @Language("SQL")
  static final String SELECT_CONTENT_IDS =
      """
      SELECT DISTINCT content_id\s
      FROM gc_live_set_contents\s
          WHERE live_set_id = ?\
      """;

  @Language("SQL")
  static final String SELECT_CONTENT_COUNT =
      """
      SELECT COUNT(DISTINCT content_id)\s
          FROM gc_live_set_contents\s
          WHERE live_set_id = ?\
      """;

  @Language("SQL")
  static final String START_IDENTIFY =
      """
      INSERT INTO gc_live_sets\s
          (live_set_id, identify_started, set_status)\s
          VALUES (?, ?, ?)\
      """;

  @Language("SQL")
  static final String FINISH_IDENTIFY =
      """
      UPDATE gc_live_sets\s
          SET identify_finished = ?, set_status = ?, error_message = ?\s
          WHERE live_set_id = ? AND set_status = ?\
      """;

  @Language("SQL")
  static final String START_EXPIRE =
      """
      UPDATE gc_live_sets\s
          SET expire_started = ?, set_status = ?\s
          WHERE live_set_id = ? AND set_status = ?\
      """;

  @Language("SQL")
  static final String FINISH_EXPIRE =
      """
      UPDATE gc_live_sets\s
          SET expire_finished = ?, set_status = ?, error_message = ?\s
          WHERE live_set_id = ? AND set_status = ?\
      """;

  @Language("SQL")
  static final String ADD_CONTENT =
      """
      INSERT INTO gc_live_set_contents\s
          (live_set_id, content_id, commit_id, content_key, content_type, metadata_location, snapshot_id)\s
          VALUES (?, ?, ?, ?, ?, ?, ?)\
      """;

  @Language("SQL")
  static final String SELECT_CONTENT_REFERENCES =
      """
      SELECT content_id, commit_id, content_key, content_type, metadata_location, snapshot_id\s
          FROM gc_live_set_contents\s
          WHERE live_set_id = ? AND content_id = ?\
      """;

  static final Map<String, String> ALL_CREATES =
      ImmutableMap.of(
          "gc_live_sets", CREATE_LIVE_SETS,
          "gc_live_set_contents", CREATE_LIVE_SET_CONTENTS,
          "gc_live_set_content_locations", CREATE_LIVE_SET_LOCATIONS,
          "gc_file_deletions", CREATE_FILE_DELETIONS);
}
