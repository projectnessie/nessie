/*
 * Copyright (C) 2020 Dremio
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
package org.apache.spark.sql.execution.datasources.v2

import org.apache.iceberg.spark.source.HasIcebergCatalog
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.connector.catalog.CatalogPlugin
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.{SparkSession, Strategy}

case class NessieExtendedDataSourceV2Strategy(
    spark: SparkSession,
    catalogs: SparkCatalogs
) extends Strategy {

  /** The current catalog if it exposes an Iceberg catalog, otherwise the
    * catalog that the command names.
    */
  private def catalogFor(catalog: Option[String]): CatalogPlugin = {
    val current = catalogs.currentCatalog(spark)
    current match {
      case _: HasIcebergCatalog => current
      case _ => catalogs.catalog(spark, catalog.getOrElse(current.name))
    }
  }

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {

    case c @ CreateReferenceCommand(
          ref,
          refTimestampOrHash,
          isBranch,
          catalog,
          reference,
          failOnCreate
        ) =>
      CreateReferenceExec(
        c.output,
        ref,
        refTimestampOrHash,
        catalogFor(catalog),
        isBranch,
        catalog,
        reference,
        failOnCreate
      ) :: Nil

    case c @ DropReferenceCommand(branch, isBranch, catalog, failOnDrop) =>
      DropReferenceExec(
        c.output,
        branch,
        catalogFor(catalog),
        isBranch,
        catalog,
        failOnDrop
      ) :: Nil

    case c @ UseReferenceCommand(branch, ts, catalog) =>
      UseReferenceExec(
        c.output,
        branch,
        catalogFor(catalog),
        ts,
        catalog
      ) :: Nil

    case c @ ListReferenceCommand(filter, startsWith, contains, catalog) =>
      ListReferenceExec(
        c.output,
        catalogFor(catalog),
        filter,
        startsWith,
        contains,
        catalog
      ) :: Nil

    case c @ ShowReferenceCommand(refName, timestampOrHash, catalog) =>
      ShowReferenceExec(
        c.output,
        refName,
        timestampOrHash,
        catalogFor(catalog),
        catalog
      ) :: Nil

    case c @ MergeBranchCommand(
          ref,
          refTimestampOrHash,
          toRefName,
          dryRun,
          defaultMergeBehavior,
          keyMergeBehaviors,
          catalog
        ) =>
      MergeBranchExec(
        c.output,
        ref,
        refTimestampOrHash,
        toRefName,
        dryRun,
        defaultMergeBehavior,
        keyMergeBehaviors,
        catalogFor(catalog),
        catalog
      ) :: Nil

    case c @ ShowLogCommand(refName, timestampOrHash, limit, catalog) =>
      ShowLogExec(
        c.output,
        refName,
        timestampOrHash,
        limit,
        catalogFor(catalog),
        catalog
      ) :: Nil

    case c @ AssignReferenceCommand(
          reference,
          isBranch,
          toRefName,
          toHash,
          catalog
        ) =>
      AssignReferenceExec(
        c.output,
        reference,
        isBranch,
        catalogFor(catalog),
        toRefName,
        toHash,
        catalog
      ) :: Nil
    case _ => Nil
  }

}
