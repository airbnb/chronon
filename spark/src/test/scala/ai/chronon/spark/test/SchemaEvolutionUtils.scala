/*
 *    Copyright (C) 2023 The Chronon Authors.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

package ai.chronon.spark.test

import ai.chronon.spark.catalog.TableUtils
import ai.chronon.spark.{LogUtils, SparkSessionBuilder}

object SchemaEvolutionUtils {

  // Computes the log schema GroupBy for the current day. The schema row of a log is stamped with the wall clock when
  // the fetcher writes it, so a date captured earlier - when the test class was constructed, say - is a day behind
  // once the test runs across UTC midnight: the backfill for that date finds no schema row and LogFlattenerJob
  // fails with "has no partitions available". The current day is never before the day the schema row was written.
  def runLogSchemaGroupBy(mockApi: MockApi, backfillStartDate: String): Unit = {
    val tableUtils = TableUtils(SparkSessionBuilder.build("log_schema_group_by_backfill"))
    runLogSchemaGroupBy(mockApi, tableUtils.partitionSpec.at(System.currentTimeMillis()), backfillStartDate)
  }

  def runLogSchemaGroupBy(mockApi: MockApi, ds: String, backfillStartDate: String): Unit = {
    val schemaGroupByConf = LogUtils.buildLogSchemaGroupBy(
      mockApi.logTable,
      Some("mock/schema_table"),
      Some(mockApi.namespace),
      Some("chronon"),
      Some(backfillStartDate)
    )
    ai.chronon.spark.GroupBy.computeBackfill(
      schemaGroupByConf,
      ds,
      TableUtils(SparkSessionBuilder.build(s"groupBy_${schemaGroupByConf.metaData.name}_backfill"))
    )
  }
}
