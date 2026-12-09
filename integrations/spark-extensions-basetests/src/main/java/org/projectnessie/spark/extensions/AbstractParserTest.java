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
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.parser.ParserInterface;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public abstract class AbstractParserTest {

  /** Creates the Nessie parser of the Spark variant under test. */
  protected abstract ParserInterface newParser(ParserInterface delegate);

  @TempDir static Path warehouse;

  private static SparkSession session() {
    return SparkSession.builder()
        .master("local[1]")
        .appName("Nessie parser tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", warehouse.toUri().toString())
        .config(
            "spark.sql.extensions",
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions")
        .getOrCreate();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"SELECT 41", "CREATE NAMESPACE foo", "DROP NAMESPACE foo", "SHOW NAMESPACES"})
  public void delegatesOnce(String sql) throws Exception {
    ParserInterface delegate = mock(ParserInterface.class);
    LogicalPlan expected = mock(LogicalPlan.class);
    when(delegate.parsePlan(sql)).thenReturn(expected);
    assertThat(newParser(delegate).parsePlan(sql)).isSameAs(expected);
    verify(delegate).parsePlan(sql);
  }

  @Test
  public void parsesNessieStatementsLocally() throws Exception {
    ParserInterface delegate = mock(ParserInterface.class);
    assertThat(newParser(delegate).parsePlan("LIST REFERENCES").nodeName())
        .isEqualTo("ListReferenceCommand");
    verifyNoInteractions(delegate);
  }

  /**
   * The parser must implement every method of the runtime {@code ParserInterface}. The compiler
   * enforces this only for abstract methods. A default method that Spark adds would otherwise
   * bypass the wrapped parser's override.
   */
  @Test
  public void overridesEveryParserMethod() throws Exception {
    Class<?> parser = newParser(mock(ParserInterface.class)).getClass();
    for (Method method : ParserInterface.class.getMethods()) {
      if (Modifier.isStatic(method.getModifiers()) || method.isSynthetic()) {
        continue;
      }
      Method actual = parser.getMethod(method.getName(), method.getParameterTypes());
      assertThat(actual.getDeclaringClass().isInterface()).as(method.toString()).isFalse();
    }
  }

  @Test
  public void sqlFunctions() {
    try (SparkSession spark = session()) {
      Assumptions.assumeTrue(spark.version().startsWith("4."));
      spark.sql("CREATE TEMPORARY FUNCTION plus_one(x INT) RETURNS INT RETURN x + 1");
      assertThat(spark.sql("SELECT plus_one(41)").head().getInt(0)).isEqualTo(42);

      spark.sql("CREATE FUNCTION default.plus_two(x INT) RETURNS INT RETURN x + 2");
      try {
        assertThat(spark.sql("SELECT default.plus_two(40)").head().getInt(0)).isEqualTo(42);
      } finally {
        spark.sql("DROP FUNCTION default.plus_two");
      }
    }
  }

  @Test
  public void bindsSqlParameters() {
    try (SparkSession spark = session()) {
      assertThat(spark.sql("SELECT :v + 1", Map.of("v", 41)).head().getInt(0)).isEqualTo(42);
      assertThat(spark.sql("SELECT ? + 1", new Object[] {41}).head().getInt(0)).isEqualTo(42);
    }
  }

  /** Spark 4.1 and later parse statements with query parameters via this method. */
  @Test
  public void parsesParameterizedStatements() throws Exception {
    Optional<Method> parsePlanWithParameters =
        Arrays.stream(ParserInterface.class.getMethods())
            .filter(m -> m.getName().equals("parsePlanWithParameters"))
            .findFirst();
    Assumptions.assumeTrue(parsePlanWithParameters.isPresent());
    Method method = parsePlanWithParameters.get();
    ParserInterface delegate = mock(ParserInterface.class);
    ParserInterface parser = newParser(delegate);
    Object context = mock(method.getParameterTypes()[1]);

    method.invoke(parser, "SELECT :v", context);
    method.invoke(verify(delegate), "SELECT :v", context);
    assertThat(((LogicalPlan) method.invoke(parser, "LIST REFERENCES", context)).nodeName())
        .isEqualTo("ListReferenceCommand");
    verifyNoMoreInteractions(delegate);
  }
}
