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
package org.apache.spark.sql.catalyst.parser.extensions

import org.apache.spark.sql.catalyst.parser.{ParameterContext, ParserInterface}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.StructType

/** The Nessie parser for Spark 4.1. */
class NessieSparkSqlExtensionsParser(wrapped: ParserInterface)
    extends NessieSparkSqlExtensionsParserBase(wrapped) {

  override def parseRoutineParam(sqlText: String): StructType =
    delegate.parseRoutineParam(sqlText)

  override def parsePlanWithParameters(
      sqlText: String,
      parameterContext: ParameterContext
  ): LogicalPlan =
    parsePlanWithDelegate(sqlText)(
      delegate.parsePlanWithParameters(_, parameterContext)
    )
}
