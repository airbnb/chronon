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

import ai.chronon.aggregator.test.{CStream, Column, NaiveAggregator}
import ai.chronon.aggregator.windowing.FiveMinuteResolution
import ai.chronon.api.Extensions._
import ai.chronon.api.{
  Aggregation,
  Builders,
  Constants,
  Derivation,
  DoubleType,
  IntType,
  LongType,
  MetaData,
  Operation,
  Source,
  StringType,
  TimeUnit,
  Window
}
import ai.chronon.online.serde.{RowWrapper, SparkConversions}
import ai.chronon.spark.Extensions._
import ai.chronon.spark._
import ai.chronon.spark.catalog.TableUtils
import com.google.gson.Gson
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types.{
  StructField,
  StructType,
  DateType => SparkDateType,
  LongType => SparkLongType,
  StringType => SparkStringType,
  TimestampType => SparkTimestampType
}
import org.apache.spark.sql.{Encoders, Row, SparkSession}
import org.junit.Assert._
import org.junit.Test

import scala.collection.mutable
import scala.util.Random

class GroupByTest {
//  lazy val spark: SparkSession = SparkSessionBuilder.build("GroupByTest", local = true)
//  implicit val tableUtils = TableUtils(spark)
  @Test
  def testSnapshotEntities(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val schema = List(
      Column("user", StringType, 10),
      Column(Constants.TimeColumn, LongType, 100), // ts = last 100 days
      Column("session_length", IntType, 10000)
    )
    val df = DataFrameGen.entities(spark, schema, 100000, 10) // ds = last 10 days
    val viewName = "test_group_by_entities"
    df.createOrReplaceTempView(viewName)
    val aggregations: Seq[Aggregation] = Seq(
      Builders
        .Aggregation(Operation.AVERAGE, "session_length", Seq(new Window(10, TimeUnit.DAYS), WindowUtils.Unbounded)))

    val groupBy = new GroupBy(aggregations, Seq("user"), df)
    val actualDf = groupBy.snapshotEntities
    val expectedDf = df.sqlContext.sql(s"""
                                          |SELECT user,
                                          |       ds,
                                          |       AVG(IF(ts  >= (unix_timestamp(ds, 'yyyy-MM-dd') - (86400*(10 - 1))) * 1000, session_length, null)) AS session_length_average_10d,
                                          |       AVG(session_length) as session_length_average
                                          |FROM $viewName
                                          |WHERE ts < unix_timestamp(ds, 'yyyy-MM-dd') * 1000 + 86400 * 1000
                                          |GROUP BY user, ds
                                          |""".stripMargin)

    val diff = Comparison.sideBySide(actualDf, expectedDf, List("user", tableUtils.partitionColumn))
    if (diff.count() > 0) {
      diff.show()
      println("diff result rows")
    }
    assertEquals(0, diff.count())
  }

  @Test
  def testSnapshotEvents(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val schema = List(
      Column("user", StringType, 10), // ts = last 10 days
      Column("session_length", IntType, 2),
      Column("rating", DoubleType, 2000)
    )

    val outputDates = CStream.genPartitions(10, tableUtils.partitionSpec)

    val df = DataFrameGen.events(spark, schema, count = 100000, partitions = 100)
    df.drop("ts") // snapshots don't need ts.
    val viewName = "test_group_by_snapshot_events"
    df.createOrReplaceTempView(viewName)
    val aggregations: Seq[Aggregation] = Seq(
      Builders.Aggregation(Operation.APPROX_UNIQUE_COUNT,
                           "session_length",
                           Seq(new Window(10, TimeUnit.DAYS), WindowUtils.Unbounded)),
      Builders.Aggregation(Operation.UNIQUE_COUNT,
                           "session_length",
                           Seq(new Window(10, TimeUnit.DAYS), WindowUtils.Unbounded)),
      Builders.Aggregation(Operation.SUM, "session_length", Seq(new Window(10, TimeUnit.DAYS)))
    )

    val groupBy = new GroupBy(aggregations, Seq("user"), df)
    val actualDf = groupBy.snapshotEvents(PartitionRange(outputDates.min, outputDates.max))
    val outputDatesRdd: RDD[Row] = spark.sparkContext.parallelize(outputDates.map(Row(_)))
    val outputDatesDf = spark.createDataFrame(outputDatesRdd, StructType(Seq(StructField("ds", SparkStringType))))
    val datesViewName = "test_group_by_snapshot_events_output_range"
    outputDatesDf.createOrReplaceTempView(datesViewName)
    val expectedDf = df.sqlContext.sql(s"""
                                          |select user,
                                          |       $datesViewName.ds,
                                          |       COUNT(DISTINCT session_length) as session_length_approx_unique_count,
                                          |       COUNT(DISTINCT session_length) as session_length_unique_count,
                                          |       COUNT(DISTINCT IF(ts  >= (unix_timestamp($datesViewName.ds, 'yyyy-MM-dd') - 86400*(10-1)) * 1000, session_length, null)) as session_length_approx_unique_count_10d,
                                          |       COUNT(DISTINCT IF(ts  >= (unix_timestamp($datesViewName.ds, 'yyyy-MM-dd') - 86400*(10-1)) * 1000, session_length, null)) as session_length_unique_count_10d,
                                          |       SUM(IF(ts  >= (unix_timestamp($datesViewName.ds, 'yyyy-MM-dd') - 86400*(10-1)) * 1000, session_length, null)) AS session_length_sum_10d,
                                          |       SUM(IF(ts  >= (unix_timestamp($datesViewName.ds, 'yyyy-MM-dd') - 86400*(10-1)) * 1000, rating, null)) AS rating_sum_10d
                                          |FROM $viewName CROSS JOIN $datesViewName
                                          |WHERE ts < unix_timestamp($datesViewName.ds, 'yyyy-MM-dd') * 1000 + ${tableUtils.partitionSpec.spanMillis}
                                          |group by user, $datesViewName.ds
                                          |""".stripMargin)

    val diff = Comparison.sideBySide(actualDf, expectedDf, List("user", tableUtils.partitionColumn))
    if (diff.count() > 0) {
      diff.show()
      println("diff result rows")
    }
    assertEquals(0, diff.count())
  }

  @Test
  def testDateAndTimestampKeys(): Unit = {
    val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val day = "2023-06-01"
    val ts = tableUtils.partitionSpec.epochMillis(day) + 3600L * 1000
    val keyMillis = ts - 48 * 3600L * 1000
    val schema = StructType(
      Seq(
        StructField("d", SparkDateType),
        StructField("t", SparkTimestampType),
        StructField("amount", SparkLongType),
        StructField(Constants.TimeColumn, SparkLongType),
        StructField(tableUtils.partitionColumn, SparkStringType)
      ))

    // DataFrame.rdd rows hold java.sql.Date / Timestamp by default and java.time.LocalDate / Instant with
    // spark.sql.datetime.java8API.enabled. Both representations of a value must hash the same.
    val keyBuilder = FastHashing.generateKeyBuilder(Array("d", "t"), schema)
    val sqlRow = Row(java.sql.Date.valueOf("2023-05-30"), new java.sql.Timestamp(keyMillis), 0L, ts, day)
    val java8Row = Row(java.time.LocalDate.parse("2023-05-30"), java.time.Instant.ofEpochMilli(keyMillis), 0L, ts, day)
    assertEquals(keyBuilder(sqlRow), keyBuilder(java8Row))
    assertNotEquals(
      keyBuilder(sqlRow),
      keyBuilder(Row(java.sql.Date.valueOf("2023-05-31"), new java.sql.Timestamp(keyMillis), 0L, ts, day)))
    assertNotEquals(
      keyBuilder(sqlRow),
      keyBuilder(Row(java.sql.Date.valueOf("2023-05-30"), new java.sql.Timestamp(keyMillis + 1), 0L, ts, day)))

    // End to end with the java8 API on, which also needs LocalDate and Instant registered with Kryo for the shuffle.
    val java8ApiKey = "spark.sql.datetime.java8API.enabled"
    val previous = spark.conf.getOption(java8ApiKey)
    spark.conf.set(java8ApiKey, "true")
    try {
      val rows = Seq(
        Row(java.time.LocalDate.parse("2023-05-30"), java.time.Instant.ofEpochMilli(keyMillis), 10L, ts, day),
        Row(java.time.LocalDate.parse("2023-05-30"), java.time.Instant.ofEpochMilli(keyMillis), 20L, ts, day),
        Row(java.time.LocalDate.parse("2023-05-31"), java.time.Instant.ofEpochMilli(keyMillis), 5L, ts, day)
      )
      val df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
      val aggregations = Seq(Builders.Aggregation(Operation.SUM, "amount", Seq(new Window(7, TimeUnit.DAYS))))
      val result = new GroupBy(aggregations, Seq("d", "t"), df)
        .snapshotEvents(PartitionRange(day, day))
        .selectExpr("CAST(d AS STRING)", "CAST(t AS LONG) * 1000", "amount_sum_7d")
        .collect()
        .map(row => (row.getString(0), row.getLong(1)) -> row.getLong(2))
        .toMap
      assertEquals(Map(("2023-05-30", keyMillis) -> 30L, ("2023-05-31", keyMillis) -> 5L), result)
    } finally {
      previous.fold(spark.conf.unset(java8ApiKey))(spark.conf.set(java8ApiKey, _))
    }
  }

  @Test
  def eventsLastKTest(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val eventSchema = List(
      Column("user", StringType, 10),
      Column("listing_view", StringType, 100)
    )
    val eventDf = DataFrameGen.events(spark, eventSchema, count = 10000, partitions = 180)
    eventDf.createOrReplaceTempView("events_last_k")

    val querySchema = List(Column("user", StringType, 10))
    val queryDf = DataFrameGen.events(spark, querySchema, count = 1000, partitions = 180)
    queryDf.createOrReplaceTempView("queries_last_k")

    val aggregations: Seq[Aggregation] = Seq(
      Builders.Aggregation(Operation.LAST_K, "listing_view", Seq(WindowUtils.Unbounded), argMap = Map("k" -> "30")),
      Builders.Aggregation(Operation.COUNT, "listing_view", Seq(WindowUtils.Unbounded))
    )
    val keys = Seq("user").toArray
    val groupBy =
      new GroupBy(aggregations,
                  keys,
                  eventDf.selectExpr("user", "ts", "concat(ts, \" \", listing_view) as listing_view"))
    val resultDf = groupBy.temporalEvents(queryDf)
    val computed = resultDf.select("user", "ts", "listing_view_last30", "listing_view_count")
    computed.show()

    val expected = eventDf.sqlContext.sql(s"""
         |SELECT
         |      events_last_k.user as user,
         |      queries_last_k.ts as ts,
         |      COLLECT_LIST(concat(CAST(events_last_k.ts AS STRING), " ", events_last_k.listing_view)) as listing_view_last30,
         |      SUM(case when events_last_k.listing_view <=> NULL then 0 else 1 end) as listing_view_count
         |FROM events_last_k CROSS JOIN queries_last_k
         |ON events_last_k.user = queries_last_k.user
         |WHERE events_last_k.ts < queries_last_k.ts
         |GROUP BY events_last_k.user, queries_last_k.ts
         |""".stripMargin)

    expected.show()

    val diff = Comparison.sideBySide(computed, expected, List("user", "ts"))
    if (diff.count() > 0) {
      println(s"Actual count: ${computed.count()}")
      println(s"Expected count: ${expected.count()}")
      println(s"Diff count: ${diff.count()}")
      println(s"diff result rows last_k_test")
      diff.show()
      diff.rdd.foreach { row =>
        val gson = new Gson()
        val computed =
          Option(row(4)).map(_.asInstanceOf[mutable.WrappedArray[String]].toArray).getOrElse(Array.empty[String])
        val expected =
          Option(row(5))
            .map(_.asInstanceOf[mutable.WrappedArray[String]].toArray.sorted.reverse.take(30))
            .getOrElse(Array.empty[String])
        val computedCount = Option(row(2)).map(_.asInstanceOf[Long]).getOrElse(0)
        val expectedCount = Option(row(3)).map(_.asInstanceOf[Long]).getOrElse(0)
        val computedStr = gson.toJson(computed)
        val expectedStr = gson.toJson(expected)
        if (computedStr != expectedStr) {
          println(s"""
                     |computed [$computedCount]: ${gson.toJson(computed)}
                     |expected [$expectedCount]: ${gson.toJson(expected)}
                     |""".stripMargin)
        }
        assertEquals(gson.toJson(computed), gson.toJson(expected))
      }
    }
  }
  @Test
  def testTemporalEvents(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val eventSchema = List(
      Column("user", StringType, 10),
      Column("session_length", IntType, 10000)
    )

    val eventDf = DataFrameGen.events(spark, eventSchema, count = 10000, partitions = 180)

    val querySchema = List(Column("user", StringType, 10))

    val queryDf = DataFrameGen.events(spark, querySchema, count = 1000, partitions = 180)

    val aggregations: Seq[Aggregation] = Seq(
      Builders.Aggregation(
        Operation.AVERAGE,
        "session_length",
        Seq(new Window(1, TimeUnit.DAYS), new Window(1, TimeUnit.HOURS), new Window(30, TimeUnit.DAYS))))

    val keys = Seq("user").toArray
    val groupBy = new GroupBy(aggregations, keys, eventDf)
    val resultDf = groupBy.temporalEvents(queryDf)

    val keyBuilder = FastHashing.generateKeyBuilder(keys, eventDf.schema)
    // naive aggregation for equivalence testing
    // this will basically explode on even moderate large table
    val queriesByKey: RDD[(KeyWithHash, Array[Long])] = queryDf
      .where("user IS NOT NULL")
      .rdd
      .groupBy(keyBuilder)
      .mapValues { rowIter =>
        rowIter.map {
          _.getAs[Long](Constants.TimeColumn)
        }.toArray
      }

    val eventsByKey: RDD[(KeyWithHash, Iterator[RowWrapper])] = eventDf.rdd
      .groupBy(keyBuilder)
      .mapValues { rowIter =>
        rowIter.map(SparkConversions.toChrononRow(_, groupBy.tsIndex)).toIterator
      }

    val windows = aggregations.flatMap(_.unpack.map(_.window)).toArray
    val tailHops = windows.map(FiveMinuteResolution.calculateTailHop)
    val naiveAggregator =
      new NaiveAggregator(groupBy.windowAggregator, windows, tailHops)
    val naiveRdd = queriesByKey.leftOuterJoin(eventsByKey).flatMap {
      case (key, (queries: Array[Long], events: Option[Iterator[RowWrapper]])) =>
        val irs = naiveAggregator.aggregate(events.map(_.toSeq).orNull, queries)
        queries.zip(irs).map {
          case (query: Long, ir: Array[Any]) =>
            (key.data :+ query, groupBy.windowAggregator.finalize(ir))
        }
    }
    val naiveDf = groupBy.toDf(naiveRdd, Seq((Constants.TimeColumn, SparkLongType)))

    val diff = Comparison.sideBySide(naiveDf, resultDf, List("user", Constants.TimeColumn))
    if (diff.count() > 0) {
      diff.show()
      println("diff result rows")
    }
    assertEquals(0, diff.count())
  }

  // Test that the output of Group by with Step Days is the same as the output without Steps (full data range)
  @Test
  def testStepDaysConsistency(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource()
    val tableUtils = TableUtils(spark)
    val testSteps = Option(30)
    val namespace = "test_steps"
    val diff = Comparison.sideBySide(
      tableUtils.sql(
        s"SELECT * FROM ${backfill(name = "unit_test_item_views_steps", source = source, endPartition = endPartition, namespace = namespace, tableUtils = tableUtils, stepDays = testSteps)}"),
      tableUtils.sql(
        s"SELECT * FROM ${backfill(name = "unit_test_item_views_no_steps", source = source, endPartition = endPartition, namespace = namespace, tableUtils = tableUtils)}"),
      List("item", tableUtils.partitionColumn)
    )
    if (diff.count() != 0) {
      diff.show(100)
    }
    assertEquals(0, diff.count())
  }

  @Test
  def testGroupByAnalyzer(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource(30)
    val tableUtils = TableUtils(spark)
    val namespace = "test_analyzer_testGroupByAnalyzer"
    val groupByConf = getSampleGroupBy("unit_analyze_test_item_views", source, namespace)
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val aggregationsMetadata =
      new Analyzer(tableUtils, groupByConf, endPartition, today)
        .analyzeGroupBy(groupByConf, enableHitter = false)
        .outputMetadata
    val outputTable = backfill(name = "unit_analyze_test_item_views",
                               source = source,
                               endPartition = endPartition,
                               namespace = namespace,
                               tableUtils = tableUtils)
    val df = tableUtils.sql(s"SELECT * FROM  ${outputTable}")
    val expectedSchema = df.schema.fields.map(field => s"${field.name} => ${field.dataType}")
    aggregationsMetadata
      .map(agg => s"${agg.name} => ${agg.columnType}")
      .foreach(s => assertTrue(expectedSchema.contains(s)))

    // feature name is constructed by input_column_operation_window
    // assert feature columns attributes mapping
    aggregationsMetadata.foreach(aggregation => {
      assertTrue(aggregation.name.contains(aggregation.operation.toLowerCase))
      assertTrue(aggregation.name.contains(aggregation.inputColumn.toLowerCase))
    })
  }

  @Test
  def testGroupByNoAggregationAnalyzer(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource(30)
    val testName = "unit_analyze_test_item_no_agg"
    val tableUtils = TableUtils(spark)
    val namespace = "test_analyzer_testGroupByNoAggregationAnalyzer"
    val groupByConf = Builders.GroupBy(
      sources = Seq(source),
      keyColumns = Seq("item"),
      aggregations = null,
      metaData = Builders.MetaData(name = testName, namespace = namespace, team = "chronon"),
      backfillStartDate = tableUtils.partitionSpec.minus(tableUtils.partitionSpec.at(System.currentTimeMillis()),
                                                         new Window(60, TimeUnit.DAYS))
    )
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val aggregationsMetadata =
      new Analyzer(tableUtils, groupByConf, endPartition, today)
        .analyzeGroupBy(groupByConf, enableHitter = false)
        .outputMetadata

    print(aggregationsMetadata)
    assertTrue(aggregationsMetadata.length == 2)

    val columns = aggregationsMetadata.map(a => a.name -> a.columnType).toMap
    assertEquals(Map(
                   "time_spent_ms" -> LongType,
                   "price" -> DoubleType
                 ),
                 columns)
  }

  @Test
  def testGroupByDerivationAnalyzer(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource(30)
    val tableUtils = TableUtils(spark)
    val namespace = "test_analyzer_testGroupByDerivation"
    val derivation = Builders.Derivation.star()
    val groupByConf =
      getSampleGroupBy("unit_analyze_test_item_views", source, namespace, Seq.empty, derivations = Seq(derivation))
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val aggregationsMetadata =
      new Analyzer(tableUtils, groupByConf, endPartition, today)
        .analyzeGroupBy(groupByConf, enableHitter = false)
        .outputMetadata
    val outputTable = backfill(name = "unit_analyze_test_item_views",
                               source = source,
                               endPartition = endPartition,
                               namespace = namespace,
                               tableUtils = tableUtils)
    val df = tableUtils.sql(s"SELECT * FROM  ${outputTable}")
    val expectedSchema = df.schema.fields.map(field => s"${field.name} => ${field.dataType}")

    // When the groupBy has derivations, the aggMetadata will only contains the name and type, which will be the same with the schema in output table.
    aggregationsMetadata
      .foreach(agg => {
        assertTrue(expectedSchema.contains(s"${agg.name} => ${agg.columnType}"))
        assertTrue(agg.operation == "Derivation")
      })
  }

  // test that OrderByLimit and OrderByLimitTimed serialization works well with Spark's data type
  @Test
  def testFirstKLastKTopKBottomKApproxUniqueCount(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource()
    val tableUtils = TableUtils(spark)
    val namespace = "test_order_by_limit"
    val aggs = Seq(
      Builders.Aggregation(operation = Operation.LAST_K,
                           inputColumn = "ts",
                           windows = Seq(
                             new Window(15, TimeUnit.DAYS),
                             new Window(60, TimeUnit.DAYS)
                           ),
                           argMap = Map("k" -> "2")),
      Builders.Aggregation(operation = Operation.FIRST_K,
                           inputColumn = "ts",
                           windows = Seq(
                             new Window(15, TimeUnit.DAYS),
                             new Window(60, TimeUnit.DAYS)
                           ),
                           argMap = Map("k" -> "2")),
      Builders.Aggregation(operation = Operation.TOP_K,
                           inputColumn = "ts",
                           windows = Seq(
                             new Window(15, TimeUnit.DAYS),
                             new Window(60, TimeUnit.DAYS)
                           ),
                           argMap = Map("k" -> "2")),
      Builders.Aggregation(operation = Operation.BOTTOM_K,
                           inputColumn = "ts",
                           windows = Seq(
                             new Window(15, TimeUnit.DAYS),
                             new Window(60, TimeUnit.DAYS)
                           ),
                           argMap = Map("k" -> "2")),
      Builders.Aggregation(operation = Operation.APPROX_UNIQUE_COUNT,
                           inputColumn = "ts",
                           windows = Seq(
                             new Window(15, TimeUnit.DAYS),
                             new Window(60, TimeUnit.DAYS)
                           ))
    )
    backfill(name = "unit_test_serialization",
             source = source,
             endPartition = endPartition,
             namespace = namespace,
             tableUtils = tableUtils,
             additionalAgg = aggs)
  }

  private def createTestSource(windowSize: Int = 365,
                               suffix: String = "",
                               partitionColOpt: Option[String] = None): (Source, String) = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val startPartition = tableUtils.partitionSpec.minus(today, new Window(windowSize, TimeUnit.DAYS))
    val endPartition = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val sourceSchema = List(
      Column("user", StringType, 10000),
      Column("item", StringType, 100),
      Column("time_spent_ms", LongType, 5000),
      Column("price", DoubleType, 100)
    )
    val namespace = "chronon_test"
    val sourceTable = s"$namespace.test_group_by_steps$suffix"

    tableUtils.createDatabase(namespace)
    val genDf =
      DataFrameGen.events(spark, sourceSchema, count = 1000, partitions = 200, partitionColOpt = partitionColOpt)
    partitionColOpt match {
      case Some(partitionCol) => genDf.save(sourceTable, partitionColumns = Seq(partitionCol))
      case None               => genDf.save(sourceTable)
    }

    val source = Builders.Source.events(
      query = Builders.Query(selects = Builders.Selects("ts", "item", "time_spent_ms", "price"),
                             startPartition = startPartition,
                             partitionColumn = partitionColOpt.orNull),
      table = sourceTable
    )
    (source, endPartition)
  }

  def backfill(name: String,
               source: Source,
               namespace: String,
               endPartition: String,
               tableUtils: TableUtils,
               stepDays: Option[Int] = None,
               additionalAgg: Seq[Aggregation] = Seq.empty): String = {
    tableUtils.createDatabase(namespace)
    val groupBy = getSampleGroupBy(name, source, namespace, additionalAgg)

    GroupBy.computeBackfill(
      groupBy,
      endPartition = endPartition,
      tableUtils = tableUtils,
      stepDays = stepDays
    )
    s"$namespace.$name"
  }

  def getSampleGroupBy(name: String,
                       source: Source,
                       namespace: String,
                       additionalAgg: Seq[Aggregation] = Seq.empty,
                       derivations: Seq[Derivation] = Seq.empty): ai.chronon.api.GroupBy = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    Builders.GroupBy(
      sources = Seq(source),
      keyColumns = Seq("item"),
      aggregations = Seq(
        Builders.Aggregation(operation = Operation.COUNT, inputColumn = "time_spent_ms"),
        Builders.Aggregation(operation = Operation.MIN,
                             inputColumn = "ts",
                             windows = Seq(
                               new Window(15, TimeUnit.DAYS),
                               new Window(60, TimeUnit.DAYS),
                               WindowUtils.Unbounded
                             )),
        Builders.Aggregation(operation = Operation.MAX, inputColumn = "ts")
      ) ++ additionalAgg,
      metaData = Builders.MetaData(name = name, namespace = namespace, team = "chronon"),
      backfillStartDate = tableUtils.partitionSpec.minus(tableUtils.partitionSpec.at(System.currentTimeMillis()),
                                                         new Window(60, TimeUnit.DAYS)),
      derivations = derivations
    )
  }

  // Test percentile Impl on Spark.
  @Test
  def testPercentiles(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource(suffix = "_percentile")
    val tableUtils = TableUtils(spark)
    val namespace = "test_percentiles"
    val aggs = Seq(
      Builders.Aggregation(
        operation = Operation.APPROX_PERCENTILE,
        inputColumn = "ts",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        ),
        argMap = Map("k" -> "128", "percentiles" -> "[0.5, 0.25, 0.75]")
      )
    )
    backfill(name = "unit_test_group_by_percentiles",
             source = source,
             endPartition = endPartition,
             namespace = namespace,
             tableUtils = tableUtils,
             additionalAgg = aggs)
  }

  @Test
  def testApproxHistograms(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource(suffix = "_approx_histogram")
    val tableUtils = TableUtils(spark)
    val namespace = "test_approx_histograms"
    val aggs = Seq(
      Builders.Aggregation(
        operation = Operation.APPROX_HISTOGRAM_K,
        inputColumn = "item",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        ),
        argMap = Map("k" -> "4")
      ),
      Builders.Aggregation(
        operation = Operation.APPROX_HISTOGRAM_K,
        inputColumn = "ts",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        ),
        argMap = Map("k" -> "4")
      ),
      Builders.Aggregation(
        operation = Operation.APPROX_HISTOGRAM_K,
        inputColumn = "price",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        ),
        argMap = Map("k" -> "4")
      )
    )
    backfill(name = "unit_test_group_by_approx_histograms",
             source = source,
             endPartition = endPartition,
             namespace = namespace,
             tableUtils = tableUtils,
             additionalAgg = aggs)

    val histogramValues = spark
      .sql("""
          |select explode(map_values(item_approx_histogram_k_15d)) as item_values
          |from test_approx_histograms.unit_test_group_by_approx_histograms
          |""".stripMargin)
      .map(row => row.getAs[Long]("item_values"))(Encoders.scalaLong)
      .collect()
      .toSet

    assert(histogramValues.nonEmpty)
    assert(!histogramValues.contains(0))
  }

  @Test
  def testReplaceJoinSource(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val namespace = "replace_join_source_ns"
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())

    val joinSource = TestUtils.getParentJoin(spark, namespace, "parent_join_table", "parent_gb")
    val query = Builders.Query(startPartition = today)
    val chainingGroupBy = TestUtils.getTestGBWithJoinSource(joinSource, query, namespace, "chaining_gb")
    val newGroupBy = GroupBy.replaceJoinSource(chainingGroupBy, PartitionRange(today, today), tableUtils, false)

    assertEquals(joinSource.metaData.outputTable, newGroupBy.sources.get(0).table)
    assertEquals(joinSource.left.topic + Constants.TopicInvalidSuffix, newGroupBy.sources.get(0).topic)
    assertEquals(query, newGroupBy.sources.get(0).query)
  }

  @Test
  def testGroupByFromChainingGB(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val namespace = "test_chaining_gb"
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val joinName = "parent_join_table"
    val parentGBName = "parent_gb"

    val joinSource = TestUtils.getParentJoin(spark, namespace, joinName, parentGBName)
    val query = Builders.Query(startPartition = today)
    val chainingGroupBy = TestUtils.getTestGBWithJoinSource(joinSource, query, namespace, "user_viewed_price_gb")
    val newGroupBy = GroupBy.from(chainingGroupBy, PartitionRange(today, today), tableUtils, true)

    //verify parent join output table is computed and
    assertTrue(spark.catalog.tableExists(s"$namespace.parent_join_table"))
    val expectedSQL =
      s"""
         |WITH latestB AS (
         |    SELECT
         |        COALESCE(A.listing, '--null--') listing,
         |        A.user,
         |        MAX(A.ts) as ts,
         |        A.ds
         |    FROM
         |        $namespace.parent_join_table  A
         |    LEFT OUTER JOIN
         |       $namespace.views_table B ON A.listing = B.listing
         |    WHERE
         |        B.ts <= A.ts AND A.ds = '$today'
         |    GROUP BY
         |        A.listing, A.user, A.ds
         |)
         |SELECT
         |    IF(latestB.listing == '--null--', null, latestB.listing) as listing,
         |    latestB.user,
         |    latestB.ts,
         |    latestB.ds,
         |    C.parent_gb_price_last
         |FROM
         |    latestB
         |JOIN
         |   $namespace.parent_join_table C
         |ON
         |    latestB.listing = COALESCE(C.listing, '--null--') AND latestB.ts = C.ts
         |""".stripMargin
    val expectedInputDf = spark.sql(expectedSQL)
    println("Expected input DF: ")
    expectedInputDf.show()
    println("Computed input DF: ")
    newGroupBy.inputDf.show()

    val diff = Comparison.sideBySide(newGroupBy.inputDf, expectedInputDf, List("listing", "user", "ds"))
    if (diff.count() > 0) {
      println(s"Actual count: ${newGroupBy.inputDf.count()}")
      println(s"Expected count: ${expectedInputDf.count()}")
      println(s"Diff count: ${diff.count()}")
      diff.show()
    }
    assertEquals(0, diff.count())
  }

  // A chained source on a parent join with an entity left gets the join's columns on its snapshot only.
  // A point-in-time backfill has to say so, rather than fail on the raw mutation rows.
  @Test
  def testTemporalBackfillOfChainedEntitySourceFailsWithReason(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val namespace = "test_chained_entity_backfill"
    tableUtils.createDatabase(namespace)
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val ds = tableUtils.partitionSpec.minus(today, new Window(3, TimeUnit.DAYS))

    val columns = Seq(Column("vendor", StringType, 10), Column("review", LongType, 10))
    val (snapshotDf, mutationsDf) = DataFrameGen.mutations(spark, columns, 1000, 7, 0.2, 1, keyColumnName = "vendor")
    val snapshotTable = s"$namespace.reviews_snapshot"
    val mutationTable = s"$namespace.reviews_mutations"
    snapshotDf.save(snapshotTable)
    mutationsDf.save(mutationTable)
    val queriesDf = DataFrameGen.events(spark, Seq(Column("vendor", StringType, 10)), 100, 7)

    def parentJoin(joinName: String, leftMutationTable: String): ai.chronon.api.Join = {
      val join = Builders.Join(
        left = Builders.Source.entities(query = Builders.Query(),
                                        snapshotTable = snapshotTable,
                                        mutationTable = leftMutationTable,
                                        mutationTopic = "reviews_mutation_topic"),
        joinParts = Seq.empty,
        metaData = Builders.MetaData(name = joinName, namespace = namespace, team = "chronon")
      )
      // the parent join's output: the snapshot, with a column that the mutation table doesn't have
      snapshotDf
        .withColumn("enriched", org.apache.spark.sql.functions.lit(1L))
        .save(join.metaData.outputTable)
      join
    }
    val joinWithMutations = parentJoin("parent_join_with_mutations", mutationTable)
    val joinWithoutMutations = parentJoin("parent_join_without_mutations", null)

    // "enriched" as the parent join's column, which the mutation table doesn't have, or as a column it has
    val joinColumn = Builders.Query(selects = Builders.Selects("vendor", "enriched"))
    val leftColumn = Builders.Query(selects = Builders.Selects.exprs("vendor" -> "vendor", "enriched" -> "review"))

    def backfillError(name: String, sources: Seq[Source]): Throwable = {
      val groupByConf = Builders.GroupBy(
        sources = sources,
        keyColumns = Seq("vendor"),
        aggregations = Seq(Builders.Aggregation(operation = Operation.SUM, inputColumn = "enriched")),
        metaData = Builders.MetaData(name = name, namespace = namespace),
        accuracy = ai.chronon.api.Accuracy.TEMPORAL
      )
      val groupBy = GroupBy.from(groupByConf, PartitionRange(ds, ds), tableUtils, computeDependency = false)
      try {
        groupBy.temporalEntities(queriesDf)
        fail(s"the point-in-time backfill of $name should fail")
        null
      } catch {
        case e: Exception => e
      }
    }
    def assertChainedEntityError(error: Throwable, reason: String, parentJoinName: String): Unit = {
      assertTrue(error.toString, error.isInstanceOf[IllegalArgumentException])
      val message = error.getMessage
      assertTrue(message, message.contains(reason))
      assertTrue(message, message.contains(s"parent join, $parentJoinName, has an entity left"))
    }

    val unresolved = backfillError("unresolved_gb", Seq(Builders.Source.joinSource(joinWithMutations, joinColumn)))
    assertChainedEntityError(unresolved, "doesn't resolve on the mutation table", "parent_join_with_mutations")

    val missing = backfillError("missing_gb", Seq(Builders.Source.joinSource(joinWithoutMutations, joinColumn)))
    assertChainedEntityError(missing, "has no mutation table", "parent_join_without_mutations")

    // The mutations of another source don't make up for the ones that the chained source lacks:
    // the backfill would apply the changes of the other source only.
    val plainSource = Builders.Source.entities(query = leftColumn,
                                               snapshotTable = snapshotTable,
                                               mutationTable = mutationTable,
                                               mutationTopic = "reviews_mutation_topic")
    val mixed =
      backfillError("mixed_gb", Seq(Builders.Source.joinSource(joinWithoutMutations, joinColumn), plainSource))
    assertChainedEntityError(mixed, "has no mutation table", "parent_join_without_mutations")

    // A failure on a source that isn't chained keeps its own error, and doesn't name the parent join of
    // another source, whose query resolves on its mutation table.
    val brokenPlainSource = Builders.Source.entities(query = joinColumn,
                                                     snapshotTable = joinWithMutations.metaData.outputTable,
                                                     mutationTable = mutationTable,
                                                     mutationTopic = "reviews_mutation_topic")
    val unrelated =
      backfillError("unrelated_gb", Seq(Builders.Source.joinSource(joinWithMutations, leftColumn), brokenPlainSource))
    assertTrue(unrelated.toString, unrelated.isInstanceOf[org.apache.spark.sql.AnalysisException])
    assertFalse(unrelated.getMessage, unrelated.getMessage.contains("parent join"))

    // a GroupBy that isn't built from a config has no mutations to read at all
    val withoutMutations = new GroupBy(
      Seq(Builders.Aggregation(operation = Operation.SUM, inputColumn = "review")),
      Seq("vendor"),
      snapshotDf
    )
    try {
      withoutMutations.temporalEntities(queriesDf)
      fail("a point-in-time backfill without mutation data should fail")
    } catch {
      case e: IllegalArgumentException => assertTrue(e.getMessage, e.getMessage.contains("without mutation data"))
    }
  }

  @Test
  def testDescriptiveStats(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource(suffix = "_descriptive_stats")
    val tableUtils = TableUtils(spark)
    val namespace = "test_descriptive_stats"
    val aggs = Seq(
      Builders.Aggregation(
        operation = Operation.VARIANCE,
        inputColumn = "price",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        )
      ),
      Builders.Aggregation(
        operation = Operation.SKEW,
        inputColumn = "price",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        )
      ),
      Builders.Aggregation(
        operation = Operation.KURTOSIS,
        inputColumn = "price",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        )
      )
    )
    val outputTable = backfill(name = "unit_test_group_by_descriptive_stats",
                               source = source,
                               endPartition = endPartition,
                               namespace = namespace,
                               tableUtils = tableUtils,
                               additionalAgg = aggs)
    val expectedInputDf = spark.sql(f"select count(*), ds from $outputTable group by ds")
    expectedInputDf.show()
  }

  @Test
  def testGroupByWithQueryPartitionColumn(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val queryPartitionColumn = "new_date_col"
    val (source, endPartition) =
      createTestSource(suffix = "_custom_p_cols", partitionColOpt = Some(queryPartitionColumn))
    val tableUtils = TableUtils(spark)
    val namespace = "test_custom_p_cols"

    val outputTable = backfill(name = "unit_test_custom_p_cols",
                               source = source,
                               endPartition = endPartition,
                               namespace = namespace,
                               tableUtils = tableUtils)

    // Resulting table has "ds" column
    val expectedInputDf = spark.sql(f"select count(*) as cnt, ds from $outputTable group by ds")
    assert(expectedInputDf.count() > 10, "Expected more than 10 rows in the result")
    expectedInputDf.select("cnt").as[Long](Encoders.scalaLong).collect().foreach { count =>
      assert(count > 0, s"Found a count value that is not greater than zero: $count")
    }
  }

  @Test
  def testBoundedUniqueCounts(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val (source, endPartition) = createTestSource(suffix = "_bounded_counts")
    val tableUtils = TableUtils(spark)
    val namespace = "test_bounded_counts"
    val aggs = Seq(
      Builders.Aggregation(
        operation = Operation.BOUNDED_UNIQUE_COUNT,
        inputColumn = "item",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        ),
        argMap = Map("k" -> "5")
      ),
      Builders.Aggregation(
        operation = Operation.BOUNDED_UNIQUE_COUNT,
        inputColumn = "price",
        windows = Seq(
          new Window(15, TimeUnit.DAYS),
          new Window(60, TimeUnit.DAYS)
        ),
        argMap = Map("k" -> "5")
      )
    )
    backfill(name = "unit_test_group_by_bounded_counts",
             source = source,
             endPartition = endPartition,
             namespace = namespace,
             tableUtils = tableUtils,
             additionalAgg = aggs)

    val result = spark.sql("""
        |select *
        |from test_bounded_counts.unit_test_group_by_bounded_counts
        |where item_bounded_unique_count_60d > 5 or price_bounded_unique_count_60d > 5
        |""".stripMargin)

    assertTrue(result.isEmpty)
  }

  @Test
  def testTemporalEventsWithDateintPartition(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)

    val eventData = Seq(
      ("user1", 1640995200000L, 100, 20231201L), // 2021-12-31 + session_length 100 + dateint 20231201
      ("user1", 1641081600000L, 150, 20231202L), // 2022-01-01 + session_length 150 + dateint 20231202
      ("user2", 1641168000000L, 200, 20231201L), // 2022-01-02 + session_length 200 + dateint 20231201
      ("user2", 1641254400000L, 250, 20231202L), // 2022-01-03 + session_length 250 + dateint 20231202
      ("user1", 1641340800000L, 300, 20231203L) // 2022-01-04 + session_length 300 + dateint 20231203
    )

    import spark.implicits._
    val eventDf = eventData.toDF("user", Constants.TimeColumn, "session_length", tableUtils.partitionColumn)

    val queryData = Seq(
      ("user1", 1641168000000L, 20231202L), // Query at 2022-01-02 with dateint 20231202
      ("user2", 1641254400000L, 20231202L) // Query at 2022-01-03 with dateint 20231202
    )

    val queryDf = queryData.toDF("user", Constants.TimeColumn, tableUtils.partitionColumn)

    val aggregations: Seq[Aggregation] = Seq(
      Builders.Aggregation(Operation.AVERAGE,
                           "session_length",
                           Seq(new Window(1, TimeUnit.DAYS), new Window(2, TimeUnit.DAYS))))

    val keys = Seq("user").toArray
    val groupBy = new GroupBy(aggregations, keys, eventDf)

    val resultDf = groupBy.temporalEvents(queryDf)

    val resultCount = resultDf.count()
    assertTrue("Should have temporal aggregation results", resultCount > 0)

    val expectedColumns = Set("user", Constants.TimeColumn) ++
      aggregations.flatMap(_.unpack.map(agg => s"session_length_${agg.operation}_${agg.window.millis}"))
    val actualColumns = resultDf.columns.toSet
    assertTrue("Result should contain user and timestamp columns",
               actualColumns.contains("user") && actualColumns.contains(Constants.TimeColumn))

    println("Temporal events result with dateint partition:")
    resultDf.show()
  }

  @Test
  def testStagingQueryViewWithGroupBy(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)

    val testDatabase = s"staging_query_view_test_${Random.alphanumeric.take(6).mkString}"
    tableUtils.createDatabase(testDatabase)

    // Create source data table with partitions
    val sourceSchema = List(
      Column("user", StringType, 20),
      Column("item", StringType, 50),
      Column("time_spent_ms", LongType, 5000),
      Column("price", DoubleType, 100)
    )

    val sourceTable = s"$testDatabase.source_events"
    val sourceDf = DataFrameGen.events(spark, sourceSchema, count = 1000, partitions = 10)
    sourceDf.save(sourceTable)

    // Create staging query configuration that creates a view (no date templates)
    val stagingQueryConf = Builders.StagingQuery(
      metaData = Builders.MetaData(name = "test_staging_view", namespace = testDatabase, team = "chronon"),
      query = s"SELECT user, item, time_spent_ms, price, ts, ds FROM $sourceTable",
      createView = true
    )

    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val stagingQueryJob = new StagingQuery(stagingQueryConf, today, tableUtils)

    // Create the staging query view using the new createStagingQueryView method
    stagingQueryJob.createStagingQueryView()

    val viewTable = s"$testDatabase.test_staging_view"

    // Now create a GroupBy that uses the staging query view as its source
    val source = Builders.Source.events(
      table = viewTable,
      query = Builders.Query(selects = Builders.Selects("user", "item", "time_spent_ms", "price", "ts"))
    )

    val aggregations = Seq(
      Builders.Aggregation(operation = Operation.COUNT, inputColumn = "time_spent_ms"),
      Builders.Aggregation(operation = Operation.AVERAGE,
                           inputColumn = "price",
                           windows = Seq(new Window(7, TimeUnit.DAYS))),
      Builders.Aggregation(operation = Operation.MAX,
                           inputColumn = "time_spent_ms",
                           windows = Seq(new Window(30, TimeUnit.DAYS)))
    )

    val groupByConf = Builders.GroupBy(
      sources = Seq(source),
      keyColumns = Seq("user"),
      aggregations = aggregations,
      metaData = Builders.MetaData(name = "test_staging_view_groupby", namespace = testDatabase, team = "chronon"),
      backfillStartDate = tableUtils.partitionSpec.minus(today, new Window(60, TimeUnit.DAYS))
    )

    // Run the GroupBy backfill
    GroupBy.computeBackfill(groupByConf, endPartition = today, tableUtils = tableUtils)

    val groupByOutputTable = s"$testDatabase.test_staging_view_groupby"
    val groupByResultFromView = tableUtils.sql(s"SELECT * FROM $groupByOutputTable")

    // Create a second GroupBy that uses the original source table (not the view) for comparison
    val sourceFromTable = Builders.Source.events(
      table = sourceTable,
      query = Builders.Query(selects = Builders.Selects("user", "item", "time_spent_ms", "price", "ts"))
    )

    val groupByConfFromTable = Builders.GroupBy(
      sources = Seq(sourceFromTable),
      keyColumns = Seq("user"),
      aggregations = aggregations,
      metaData = Builders.MetaData(name = "test_source_table_groupby", namespace = testDatabase, team = "chronon"),
      backfillStartDate = tableUtils.partitionSpec.minus(today, new Window(60, TimeUnit.DAYS))
    )

    GroupBy.computeBackfill(groupByConfFromTable, endPartition = today, tableUtils = tableUtils)
    val groupByOutputTableFromSource = s"$testDatabase.test_source_table_groupby"
    val groupByResultFromSource = tableUtils.sql(s"SELECT * FROM $groupByOutputTableFromSource")

    // Compare the GroupBy results from view vs source table to ensure they match
    val diff = Comparison.sideBySide(groupByResultFromView, groupByResultFromSource, List("user", "ds"))
    if (diff.count() > 0) {
      val logger = org.slf4j.LoggerFactory.getLogger(getClass)
      logger.info(s"View result count: ${groupByResultFromView.count()}")
      logger.info(s"Source result count: ${groupByResultFromSource.count()}")
      logger.info(s"Diff count: ${diff.count()}")
      diff.show()
    }
    assertEquals(0, diff.count())

    // Verify we can query the results successfully with partition pushdown
    val filteredResult = tableUtils.sql(s"""
      SELECT user, time_spent_ms_count
      FROM $groupByOutputTable
      WHERE ds >= '${tableUtils.partitionSpec.minus(today, new Window(7, TimeUnit.DAYS))}'
    """)
    assertTrue("Should be able to filter GroupBy results", filteredResult.count() >= 0)
  }

  /**
    * Test that GroupBy derivations without wildcards preserve infrastructure columns (keys, partition, time).
    * This validates the fix for the bug where derivations would drop necessary columns.
    */
  @Test
  def testGroupByDerivationsPreserveInfrastructureColumns(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByDerivationsTest_" + Random.alphanumeric.take(6).mkString, local = true)
    val tableUtils = TableUtils(spark)
    val namespace = "test_derivations_infra_" + Random.alphanumeric.take(6).mkString
    tableUtils.createDatabase(namespace)

    // Create a simple events table
    val eventsTable = s"$namespace.events"
    val eventsData = List(
      Column("user", StringType, 100),
      Column("item", StringType, 100),
      Column("value", LongType, 1000)
    )
    DataFrameGen.events(spark, eventsData, 50, partitions = 10).save(eventsTable)

    // Create GroupBy with derivations WITHOUT wildcards
    // Before fix, this would drop key columns and partition column
    val groupByConf = Builders.GroupBy(
      sources = Seq(
        Builders.Source.events(
          table = eventsTable,
          query = Builders.Query(
            selects = Builders.Selects("value"),
            startPartition = tableUtils.partitionSpec.minus(tableUtils.partitionSpec.at(System.currentTimeMillis()),
                                                            new Window(30, TimeUnit.DAYS))
          )
        )
      ),
      keyColumns = Seq("user"),
      aggregations = Seq(
        Builders.Aggregation(operation = Operation.SUM, inputColumn = "value"),
        Builders.Aggregation(operation = Operation.AVERAGE, inputColumn = "value")
      ),
      derivations = Seq(
        // NO WILDCARD! This used to drop infrastructure columns
        Builders.Derivation(name = "total", expression = "value_sum"),
        Builders.Derivation(name = "avg", expression = "value_average")
      ),
      metaData = Builders.MetaData(name = "test_derivations_infra", namespace = namespace, team = "chronon"),
      backfillStartDate = tableUtils.partitionSpec.minus(tableUtils.partitionSpec.at(System.currentTimeMillis()),
                                                         new Window(60, TimeUnit.DAYS))
    )

    // Run the GroupBy backfill
    val outputTable = groupByConf.metaData.outputTable
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val endPartition = tableUtils.partitionSpec.minus(today, new Window(5, TimeUnit.DAYS))

    GroupBy.computeBackfill(groupByConf, endPartition, tableUtils)

    // Verify the output has infrastructure columns
    val result = tableUtils.sql(s"SELECT * FROM $outputTable LIMIT 10")
    val resultColumns = result.columns.toSet

    // Create expected schema: infrastructure columns + derived columns ONLY (no original aggregations without wildcard)
    val expectedSchema = Set(
      "user", // Key column
      tableUtils.partitionColumn, // Partition column (ds)
      "total", // Derived column
      "avg" // Derived column
    )

    // Verify schema matches exactly (Set comparison ensures exact match)
    assertEquals(
      s"Output schema should match expected schema exactly. " +
        s"Expected: ${expectedSchema.mkString(", ")}, " +
        s"Actual: ${resultColumns.mkString(", ")}",
      expectedSchema,
      resultColumns
    )

    println(s"✅ GroupBy derivations correctly preserved infrastructure columns:")
    println(s"   Columns: ${result.columns.mkString(", ")}")
    result.show(5)
  }

  @Test
  def testNoHistoricalBackfill(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val tableUtils = TableUtils(spark)
    val namespace = "test_no_historical_backfill_gb" + "_" + Random.alphanumeric.take(6).mkString
    tableUtils.createDatabase(namespace)
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val sixtyDaysAgo = tableUtils.partitionSpec.minus(today, new Window(60, TimeUnit.DAYS))
    val endPartition = tableUtils.partitionSpec.minus(today, new Window(5, TimeUnit.DAYS))

    val schema = List(
      Column("item", StringType, 100),
      Column("price", DoubleType, 500)
    )
    val sourceTable = s"$namespace.items_no_historical_backfill"
    DataFrameGen.entities(spark, schema, 1000, partitions = 100).save(sourceTable)

    val source = Builders.Source.entities(
      query = Builders.Query(selects = Builders.Selects("price"), startPartition = sixtyDaysAgo),
      snapshotTable = sourceTable
    )
    val groupByConf = Builders.GroupBy(
      sources = Seq(source),
      keyColumns = Seq("item"),
      aggregations = Seq(Builders.Aggregation(operation = Operation.AVERAGE, inputColumn = "price")),
      metaData = Builders.MetaData(name = "test.item_no_historical_backfill",
                                   namespace = namespace,
                                   team = "chronon",
                                   historicalBackill = false),
      backfillStartDate = sixtyDaysAgo
    )

    GroupBy.computeBackfill(groupByConf, endPartition, tableUtils)

    val outputTable = groupByConf.metaData.outputTable
    val partitions = tableUtils.partitions(outputTable)
    assertEquals(s"Expected only 1 partition ($endPartition), got: $partitions", 1, partitions.size)
    assertEquals(endPartition, partitions.head)
  }

  @Test
  def testHistoricalBackfillUnset(): Unit = {
    lazy val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    val tableUtils = TableUtils(spark)
    val namespace = "test_historical_backfill_unset_gb" + "_" + Random.alphanumeric.take(6).mkString
    tableUtils.createDatabase(namespace)
    val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
    val tenDaysAgo = tableUtils.partitionSpec.minus(today, new Window(10, TimeUnit.DAYS))
    val fiveDaysAgo = tableUtils.partitionSpec.minus(today, new Window(5, TimeUnit.DAYS))

    val schema = List(
      Column("item", StringType, 100),
      Column("price", DoubleType, 500)
    )
    val sourceTable = s"$namespace.items_historical_backfill_unset"
    DataFrameGen.entities(spark, schema, 1000, partitions = 100).save(sourceTable)

    val source = Builders.Source.entities(
      query = Builders.Query(selects = Builders.Selects("price"), startPartition = tenDaysAgo),
      snapshotTable = sourceTable
    )

    val metaData = new MetaData()
    metaData.setName("test.item_historical_backfill_unset")
    metaData.setOutputNamespace(namespace)
    metaData.setTeam("chronon")
    assert(!metaData.isSetHistoricalBackfill, "historicalBackfill should not be set for this test")

    val groupByConf = Builders.GroupBy(
      sources = Seq(source),
      keyColumns = Seq("item"),
      aggregations = Seq(Builders.Aggregation(operation = Operation.AVERAGE, inputColumn = "price")),
      metaData = metaData,
      backfillStartDate = tenDaysAgo
    )

    GroupBy.computeBackfill(groupByConf, fiveDaysAgo, tableUtils)

    val outputTable = groupByConf.metaData.outputTable
    val partitions = tableUtils.partitions(outputTable)
    assertTrue(
      s"Expected multiple partitions from $tenDaysAgo when historicalBackfill is unset, got: $partitions",
      partitions.size > 1
    )
    assertTrue(
      s"Expected $tenDaysAgo in partitions when historicalBackfill is unset, got: $partitions",
      partitions.contains(tenDaysAgo)
    )
  }

  @Test
  def testKeysWithSameConcatenatedBytesStayDistinct(): Unit = {
    val spark: SparkSession =
      SparkSessionBuilder.build("GroupByTest" + "_" + Random.alphanumeric.take(6).mkString, local = true)
    implicit val tableUtils = TableUtils(spark)
    val day = "2023-06-01"
    val ts = tableUtils.partitionSpec.epochMillis(day) + 3600L * 1000
    val schema = StructType(
      Seq(
        StructField("k1", SparkStringType),
        StructField("k2", SparkStringType),
        StructField("amount", SparkLongType),
        StructField(Constants.TimeColumn, SparkLongType),
        StructField(tableUtils.partitionColumn, SparkStringType)
      ))
    // ("1", "23") and ("12", "3"), and (null, "a") and ("a", null), concatenate to the same key bytes.
    val rows = Seq(
      Row("1", "23", 10L, ts, day),
      Row("12", "3", 1000L, ts, day),
      Row(null, "a", 100L, ts, day),
      Row("a", null, 200L, ts, day)
    )
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
    val aggregations = Seq(Builders.Aggregation(Operation.SUM, "amount", Seq(new Window(7, TimeUnit.DAYS))))

    val result = new GroupBy(aggregations, Seq("k1", "k2"), df)
      .snapshotEvents(PartitionRange(day, day))
      .collect()
      .map(row => (row.getAs[String]("k1"), row.getAs[String]("k2")) -> row.getAs[Long]("amount_sum_7d"))
      .toMap
    val expected: Map[(String, String), Long] =
      Map(("1", "23") -> 10L, ("12", "3") -> 1000L, (null, "a") -> 100L, ("a", null) -> 200L)
    assertEquals(expected, result)
  }
}
