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
package org.projectnessie.spark.extensions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.apache.spark.sql.catalyst.parser.ParserInterface;
import org.apache.spark.sql.catalyst.parser.extensions.NessieSparkSqlExtensionsParser;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public abstract class AbstractParserTest {
  @ParameterizedTest
  @ValueSource(
      strings = {"SELECT 41", "CREATE NAMESPACE foo", "DROP NAMESPACE foo", "SHOW NAMESPACES"})
  public void delegatesOnce(String sql) throws Exception {
    ParserInterface delegate = mock(ParserInterface.class);
    LogicalPlan expected = mock(LogicalPlan.class);
    when(delegate.parsePlan(sql)).thenReturn(expected);
    assertThat(new NessieSparkSqlExtensionsParser(delegate).parsePlan(sql)).isSameAs(expected);
    verify(delegate).parsePlan(sql);
  }

  @Test
  public void parsesNessieStatementsLocally() {
    ParserInterface delegate = mock(ParserInterface.class);
    assertThat(new NessieSparkSqlExtensionsParser(delegate).parsePlan("LIST REFERENCES").nodeName())
        .isEqualTo("ListReferenceCommand");
    verifyNoInteractions(delegate);
  }
}
