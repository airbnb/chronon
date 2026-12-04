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

import org.slf4j.LoggerFactory
import ai.chronon.aggregator.test.Column
import ai.chronon.aggregator.windowing.TsUtils
import ai.chronon.api
import ai.chronon.api.Constants.ChrononMetadataKey
import ai.chronon.api.Extensions.{GroupByOps, JoinOps, MetadataOps}
import ai.chronon.api._
import ai.chronon.online.Fetcher.Request
import ai.chronon.online.MetadataStore
import ai.chronon.online.serde.SparkConversions
import ai.chronon.spark.Extensions._
import ai.chronon.spark.catalog.TableUtils
import ai.chronon.spark.{Join => _, _}
import junit.framework.TestCase
import org.apache.spark.sql.catalyst.expressions.GenericRow
import org.apache.spark.sql.functions.{col, from_unixtime, lit}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.junit.Assert.{assertEquals, assertTrue}
import org.scalatest.Assertions.intercept

import java.lang
import java.util.TimeZone
import java.util.concurrent.Executors
import scala.collection.Seq
import scala.concurrent.ExecutionContext
import scala.util.Random
import scala.util.ScalaJavaConversions._

class ChainingFetcherTest extends TestCase {
  @transient lazy val logger = LoggerFactory.getLogger(getClass)
  val sessionName = "ChainingFetcherTest"
  val spark: SparkSession = SparkSessionBuilder.build(sessionName, local = true)
  private val tableUtils = TableUtils(spark)
  TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
  private val today = tableUtils.partitionSpec.at(System.currentTimeMillis())
  def toTs(arg: String): Long = TsUtils.datetimeToTs(arg)

  /**
    * This test group by is trying to get the latest rating of listings a user viewed in the last 7 days.
    * Parent Join: lasted price a certain user viewed
    * Chained Join: latest rating of the listings the user viewed in the last 7 days
    */
  def generateMutationData(namespace: String, accuracy: Accuracy, extraViewRows: Seq[Row] = Seq.empty): api.Join = {
    tableUtils.createDatabase(namespace)
    // left user views table
    // {listing, user, ts, ds}
    val viewsSchema = StructType(
      "listing_events_fetcher",
      Array(
        StructField("user", LongType),
        StructField("listing", LongType),
        StructField("ts", LongType),
        StructField("ds", StringType)
      )
    )
    val viewsData = Seq(
      Row(12L, 59L, toTs("2021-04-15 10:00:00"), "2021-04-15"),
      Row(12L, 1L, toTs("2021-04-15 08:00:00"), "2021-04-15"),
      Row(12L, 123L, toTs("2021-04-15 12:00:00"), "2021-04-15"),
      Row(88L, 1L, toTs("2021-04-15 11:00:00"), "2021-04-15"),
      Row(88L, 59L, toTs("2021-04-15 01:10:00"), "2021-04-15"),
      Row(88L, 456L, toTs("2021-04-15 12:00:00"), "2021-04-15")
    ) ++ extraViewRows
    // {listing, ts, rating, ds}
    val ratingSchema = StructType(
      "listing_ratings_fetcher",
      Array(StructField("listing", LongType),
            StructField("ts", LongType),
            StructField("rating", IntType),
            StructField("ds", StringType))
    )
    val ratingData = Seq(
      Row(1L, toTs("2021-04-13 00:30:00"), 3, "2021-04-13"),
      Row(1L, toTs("2021-04-15 09:30:00"), 4, "2021-04-15"),
      Row(59L, toTs("2021-04-13 00:30:00"), 5, "2021-04-13"),
      Row(59L, toTs("2021-04-15 02:30:00"), 6, "2021-04-15"),
      Row(123L, toTs("2021-04-13 01:40:00"), 7, "2021-04-13"),
      Row(123L, toTs("2021-04-14 03:40:00"), 8, "2021-04-14"),
      Row(456L, toTs("2021-04-15 20:45:00"), 10, "2021-04-15")
    )

    val sourceData: Map[StructType, Seq[Row]] = Map(
      viewsSchema -> viewsData,
      ratingSchema -> ratingData
    )

    sourceData.foreach {
      case (schema, rows) =>
        spark
          .createDataFrame(rows.toJava, SparkConversions.fromChrononSchema(schema))
          .save(s"$namespace.${schema.name}")

    }
    logger.info("saved all data hand written for fetcher test")

    val startPartition = "2021-04-13"
    val endPartition = "2021-04-16"
    val rightSource = Builders.Source.events(
      query = Builders.Query(
        selects = Map("listing" -> "listing", "ts" -> "ts", "rating" -> "rating"),
        startPartition = startPartition,
        endPartition = endPartition
      ),
      table = s"$namespace.${ratingSchema.name}",
      topic = "rating_test_topic"
    )

    val leftSource =
      Builders.Source.events(
        query = Builders.Query(
          selects = Builders.Selects("user", "listing", "ts"),
          startPartition = startPartition
        ),
        table = s"$namespace.${viewsSchema.name}"
      )

    val groupBy = Builders.GroupBy(
      sources = Seq(rightSource),
      keyColumns = Seq("listing"),
      aggregations = Seq(
        Builders.Aggregation(
          operation = Operation.LAST,
          inputColumn = "rating",
          windows = null
        )
      ),
      accuracy = accuracy,
      metaData = Builders.MetaData(name = "fetcher_parent_gb", namespace = namespace, team = "chronon")
    )

    val joinConf = Builders.Join(
      left = leftSource,
      joinParts = Seq(Builders.JoinPart(groupBy = groupBy)),
      metaData = Builders.MetaData(name = "fetcher_parent_join", namespace = namespace, team = "chronon")
    )
    joinConf
  }

  /**
    * @param chainingGroupByCustomJson customJson for the chaining GroupBy (e.g. push-mode flags)
    * @param streamParentLeft when true the parent join's left source gets a topic, which makes the
    *                         chaining GroupBy a streaming GroupBy served through JoinSourceRunner
    */
  def generateChainingJoinData(namespace: String,
                               accuracy: Accuracy,
                               chainingGroupByCustomJson: String = null,
                               streamParentLeft: Boolean = false): api.Join = {
    tableUtils.createDatabase(namespace)
    // User search listing event. Schema: user, listing, ts, ds
    val searchSchema = StructType(
      "user_search_listing_event",
      Array(StructField("user", LongType),
            StructField("listing", LongType),
            StructField("ts", LongType),
            StructField("ds", StringType))
    )

    val searchData = Seq(
      Row(12L, 59L, toTs("2021-04-18 10:00:00"), "2021-04-18"),
      Row(12L, 123L, toTs("2021-04-18 13:45:00"), "2021-04-18"),
      Row(88L, 1L, toTs("2021-04-18 00:10:00"), "2021-04-18"),
      Row(88L, 59L, toTs("2021-04-18 23:10:00"), "2021-04-18"),
      Row(88L, 456L, toTs("2021-04-18 03:10:00"), "2021-04-18"),
      Row(68L, 123L, toTs("2021-04-17 23:55:00"), "2021-04-18")
    ).toList

    TestUtils.makeDf(spark, searchSchema, searchData).save(s"$namespace.${searchSchema.name}")
    logger.info("Created user search table.")

    // construct chaining join
    val startPartition = "2021-04-14"
    val endPartition = "2021-04-18"

    // When streaming the parent left, add view events on the serving day so the chained stream has
    // rows to enrich and write; the batch upload only covers days before it.
    val servingDayViews =
      if (streamParentLeft)
        Seq(
          Row(12L, 59L, toTs("2021-04-18 09:00:00"), "2021-04-18"),
          Row(88L, 1L, toTs("2021-04-18 11:00:00"), "2021-04-18"),
          Row(68L, 123L, toTs("2021-04-18 12:00:00"), "2021-04-18")
        )
      else Seq.empty[Row]
    val joinSource = generateMutationData(namespace, accuracy, servingDayViews)
    if (streamParentLeft) {
      // MockStreamBuilder reads the topic name as a table, so the topic is the left table itself.
      joinSource.getLeft.getEvents.setTopic(joinSource.getLeft.getEvents.getTable)
    }
    val query = Builders.Query(startPartition = startPartition, endPartition = endPartition)
    val chainingGroupby = Builders.GroupBy(
      sources = Seq(Builders.Source.joinSource(joinSource, query)),
      keyColumns = Seq("user"),
      aggregations = Seq(
        Builders.Aggregation(operation = Operation.LAST_K,
                             argMap = Map("k" -> "10"),
                             inputColumn = "fetcher_parent_gb_rating_last",
                             windows = Seq(new Window(7, TimeUnit.DAYS)))
      ),
      metaData = Builders.MetaData(name = "chaining_gb", namespace = namespace, customJson = chainingGroupByCustomJson),
      accuracy = accuracy
    )

    val leftSource =
      Builders.Source.events(
        query = Builders.Query(
          selects = Builders.Selects("user", "listing", "ts"),
          startPartition = startPartition,
          endPartition = endPartition
        ),
        table = s"$namespace.${searchSchema.name}"
      )

    Builders.Join(
      left = leftSource,
      joinParts = Seq(Builders.JoinPart(groupBy = chainingGroupby)),
      metaData = Builders.MetaData(name = "chaining_join", namespace = namespace, team = "chronon")
    )
  }

  def executeFetch(joinConf: api.Join, endDs: String, namespace: String): (DataFrame, Seq[Row]) = {
    implicit val executionContext: ExecutionContext = ExecutionContext.fromExecutor(Executors.newFixedThreadPool(1))
    implicit val tableUtils: TableUtils = TableUtils(spark)
    val kvStoreFunc = () => OnlineUtils.buildInMemoryKVStore("ChainingFetcherTest")
    val inMemoryKvStore = kvStoreFunc()
    val mockApi = new MockApi(kvStoreFunc, namespace)

    val joinedDf = new ai.chronon.spark.Join(joinConf, endDs, tableUtils).computeJoin()
    val joinTable = s"$namespace.join_test_expected_${joinConf.metaData.cleanName}"
    joinedDf.save(joinTable)
    logger.info("=== Expected join table computed: === " + joinTable)
    joinedDf.show()

    val endDsExpected = tableUtils.sql(s"SELECT * FROM $joinTable WHERE ds='$endDs'")
    joinConf.joinParts.toScala.foreach(jp =>
      OnlineUtils.serve(tableUtils, inMemoryKvStore, kvStoreFunc, namespace, endDs, jp.groupBy))

    // Extract queries for the EndDs from the computedJoin results and eliminating computed aggregation values
    val endDsEvents = {
      tableUtils.sql(
        s"SELECT * FROM $joinTable WHERE ts >= unix_timestamp('$endDs', '${tableUtils.partitionSpec.format}')")
    }
    val endDsQueries = endDsEvents.drop(endDsEvents.schema.fieldNames.filter(_.contains("fetcher")): _*)
    logger.info("Queries:")
    endDsQueries.show()

    val keys = joinConf.leftKeyCols
    val keyIndices = keys.map(endDsQueries.schema.fieldIndex)
    val tsIndex = endDsQueries.schema.fieldIndex(Constants.TimeColumn)
    val metadataStore = new MetadataStore(inMemoryKvStore, timeoutMillis = 10000)
    inMemoryKvStore.create(ChrononMetadataKey)
    metadataStore.putJoinConf(joinConf)

    def buildRequests(lagMs: Int = 0): Array[Request] =
      endDsQueries.rdd
        .map { row =>
          val keyMap = keyIndices.indices.map { idx =>
            keys(idx) -> row.get(keyIndices(idx)).asInstanceOf[AnyRef]
          }.toMap
          val ts = row.get(tsIndex).asInstanceOf[Long]
          Request(joinConf.metaData.nameToFilePath, keyMap, Some(ts - lagMs))
        }
        .collect()

    val requests = buildRequests()

    //fetch
    val columns = endDsExpected.schema.fields.map(_.name)
    val responseRows: Seq[Row] =
      FetcherTestUtil.joinResponses(spark, requests, mockApi)._1.map { res =>
        val all: Map[String, AnyRef] =
          res.request.keys ++
            res.values.get ++
            Map(tableUtils.partitionColumn -> today) ++
            Map(Constants.TimeColumn -> new lang.Long(res.request.atMillis.get))
        val values: Array[Any] = columns.map(all.get(_).orNull)
        SparkConversions
          .toSparkRow(values, StructType.from("record", SparkConversions.toChrononSchema(endDsExpected.schema)))
          .asInstanceOf[GenericRow]
      }

    logger.info(endDsExpected.schema.pretty)
    (endDsExpected, responseRows)
  }

  // compare the result of fetched response with the expected result
  def compareTemporalFetch(joinConf: api.Join,
                           endDs: String,
                           expectedDf: DataFrame,
                           responseRows: Seq[Row],
                           ignoreCol: String): Unit = {
    // comparison
    val keys = joinConf.leftKeyCols
    val keyishColumns = keys.toList ++ List(tableUtils.partitionColumn, Constants.TimeColumn)
    val responseRdd = tableUtils.sparkSession.sparkContext.parallelize(responseRows.toSeq)
    var responseDf = tableUtils.sparkSession.createDataFrame(responseRdd, expectedDf.schema)
    if (endDs != today) {
      responseDf = responseDf.drop("ds").withColumn("ds", lit(endDs))
    }
    logger.info("expected:")
    expectedDf.show()
    logger.info("response:")
    responseDf.show()

    // remove user during comparison since `user` is not the key
    val diff = Comparison.sideBySide(responseDf.drop(ignoreCol),
                                     expectedDf.drop(ignoreCol),
                                     keyishColumns,
                                     aName = "online",
                                     bName = "offline")
    assertEquals(expectedDf.count(), responseDf.count())
    if (diff.count() > 0) {
      logger.info(s"Total count: ${responseDf.count()}")
      logger.info(s"Diff count: ${diff.count()}")
      logger.info(s"diff result rows:")
      diff
        .withTimeBasedColumn("ts_string", "ts", "yy-MM-dd HH:mm")
        .select("ts_string", diff.schema.fieldNames: _*)
        .show()
    }
    assertEquals(0, diff.count())
  }

  def testFetchParentJoin(): Unit = {
    val namespace = "parent_join_fetch"
    val joinConf = generateMutationData(namespace, Accuracy.TEMPORAL)
    val (expected, fetcherResponse) = executeFetch(joinConf, "2021-04-15", namespace)
    compareTemporalFetch(joinConf, "2021-04-15", expected, fetcherResponse, "user")
  }

  def testFetchChainingDeterministic(): Unit = {
    val namespace = "chaining_fetch"
    val chainingJoinConf = generateChainingJoinData(namespace, Accuracy.TEMPORAL)
    assertTrue(chainingJoinConf.joinParts.get(0).groupBy.sources.get(0).isSetJoinSource)

    val (expected, fetcherResponse) = executeFetch(chainingJoinConf, "2021-04-18", namespace)
    compareTemporalFetch(chainingJoinConf, "2021-04-18", expected, fetcherResponse, "listing")
  }

  /**
    * Push mode end to end: the chained streaming query writes from executors via
    * multiPutWithNotification, and every written row must produce exactly one notification on the
    * configured topic. Local Spark still serializes the Api into the task closure, so an Api
    * implementation whose transient state does not survive the hop fails this test.
    */
  def testChainingPushModePublishesOneNotificationPerWrite(): Unit = {
    val namespace = "chaining_push_mode"
    val endDs = "2021-04-18"
    val topic = "chaining_push_mode_topic"
    val customJson = s"""{"enable_write_notifications": true, "notification_topic_override": "$topic"}"""
    val chainingJoinConf = generateChainingJoinData(namespace, Accuracy.TEMPORAL, customJson, streamParentLeft = true)
    val chainingGroupBy = chainingJoinConf.joinParts.get(0).groupBy
    assertTrue("chaining GroupBy must have a streaming join source", chainingGroupBy.streamingSource.isDefined)
    val streamingDataset = chainingGroupBy.streamingDataset
    InMemoryKvStore.notifications.clear()

    // The chained stream fetches the parent join per event, so the parent GroupBy must be served first.
    implicit val tableUtils: TableUtils = TableUtils(spark)
    val kvStoreFunc = () => OnlineUtils.buildInMemoryKVStore("ChainingFetcherTest")
    val store = kvStoreFunc()
    val parentJoin = chainingGroupBy.streamingSource.get.getJoinSource.getJoin
    parentJoin.joinParts.toScala.foreach(jp =>
      OnlineUtils.serve(tableUtils, store, kvStoreFunc, namespace, endDs, jp.groupBy, dropDsOnWrite = true))

    // executeFetch serves the chaining GroupBy, which runs the chained streaming query and writes the
    // serving-day rows from executors. Offline parity of those streamed rows is not this test's concern;
    // it checks that every executor-side write published a notification.
    val (_, fetcherResponse) = executeFetch(chainingJoinConf, endDs, namespace)
    assertTrue("fetch should return rows", fetcherResponse.nonEmpty)

    val notifications = InMemoryKvStore.notificationsFor(streamingDataset)
    val writtenRows = store.database
      .get(streamingDataset)
      .values()
      .iterator()
      .toScala
      .map(_.size)
      .sum
    assertTrue(s"expected streaming writes for $streamingDataset", writtenRows > 0)
    assertEquals(s"one notification per written row on $streamingDataset", writtenRows, notifications.size)
    assertTrue("all notifications carry the configured topic", notifications.forall(_.topic == topic))
    assertTrue("all notified writes succeeded", notifications.forall(_.writeSucceeded))
  }

  /**
    * Chaining join whose chained GroupBy sits on a parent join with an entity left side: the latest
    * ratings of the listings a user inquired about in the last 7 days.
    * All of the data is random. Every inquiry is created at `created_ts` and lands in the mutation
    * table some time later the same day, so the order the inquiries were mutated in is not the
    * order they were created in.
    */
  def generateEntityLeftChainingJoinData(namespace: String,
                                         endDs: String,
                                         joinSourceTimeColumn: String = "created_ts"): api.Join = {
    tableUtils.createDatabase(namespace)
    val partitionSpec = tableUtils.partitionSpec
    // DataFrameGen draws timestamps up to now. Move them back to end with the serving day, so that
    // the serving day is a full day of data whatever time the test runs at.
    val shiftMillis = System.currentTimeMillis() - partitionSpec.epochMillis(partitionSpec.after(endDs))
    def randomEvents(columns: Seq[Column], count: Int, days: Int): DataFrame = {
      val events = DataFrameGen.events(spark, columns, count, days).na.drop().dropDuplicates(Constants.TimeColumn)
      val shifted = events.withColumn(Constants.TimeColumn, col(Constants.TimeColumn) - shiftMillis)
      shifted.withColumn(tableUtils.partitionColumn,
                         from_unixtime(col(Constants.TimeColumn) / 1000, partitionSpec.format))
    }

    // {listing, rating, ts, ds}
    val ratingTable = s"$namespace.listing_ratings"
    randomEvents(Seq(Column("listing", LongType, 20), Column("rating", IntType, 100)), count = 500, days = 10)
      .save(ratingTable)

    // Inquiries a user made about a listing. Each is inserted once, at `mutation_ts`.
    val inquirySchema = StructType(
      "listing_inquiries",
      Array(StructField("user", LongType),
            StructField("listing", LongType),
            StructField("created_ts", LongType),
            StructField("ds", StringType))
    )
    val inquiryMutationSchema = StructType(
      "listing_inquiries_mutations",
      Array(
        StructField("user", LongType),
        StructField("listing", LongType),
        StructField("created_ts", LongType),
        StructField("mutation_ts", LongType),
        StructField("is_before", BooleanType),
        StructField("ds", StringType)
      )
    )
    val inquiryMutations =
      randomEvents(Seq(Column("user", LongType, 5), Column("listing", LongType, 20)), count = 400, days = 4)
        .collect()
        .map { inquiry =>
          val createdTs = inquiry.getAs[Long](Constants.TimeColumn)
          val ds = inquiry.getAs[String](tableUtils.partitionColumn)
          val dayEndTs = partitionSpec.epochMillis(partitionSpec.after(ds))
          val mutationTs = createdTs + (Random.nextDouble() * (dayEndTs - createdTs)).toLong
          Row(inquiry.getAs[Long]("user"), inquiry.getAs[Long]("listing"), createdTs, mutationTs, false, ds)
        }
        .toList
    // the snapshot of a day holds every inquiry inserted up to that day
    val inquiryDays = inquiryMutations.map(_.getString(5)).distinct
    val inquirySnapshots = for {
      ds <- inquiryDays
      inquiry <- inquiryMutations if inquiry.getString(5) <= ds
    } yield Row(inquiry.get(0), inquiry.get(1), inquiry.get(2), ds)
    TestUtils.makeDf(spark, inquirySchema, inquirySnapshots).save(s"$namespace.${inquirySchema.name}")
    TestUtils.makeDf(spark, inquiryMutationSchema, inquiryMutations).save(s"$namespace.${inquiryMutationSchema.name}")

    // {user, ts, ds} - all on the serving day
    val searchTable = s"$namespace.user_searches"
    randomEvents(Seq(Column("user", LongType, 5)), count = 100, days = 1).save(searchTable)

    val ratingGroupBy = Builders.GroupBy(
      sources = Seq(
        Builders.Source.events(
          query = Builders.Query(selects = Builders.Selects("listing", "ts", "rating"),
                                 startPartition = partitionSpec.minus(endDs, new Window(10, TimeUnit.DAYS))),
          table = ratingTable,
          topic = "entity_left_rating_topic"
        )),
      keyColumns = Seq("listing"),
      aggregations = Seq(Builders.Aggregation(operation = Operation.LAST, inputColumn = "rating", windows = null)),
      accuracy = Accuracy.TEMPORAL,
      metaData = Builders.MetaData(name = "entity_left_parent_gb", namespace = namespace, team = "chronon")
    )
    val startPartition = inquiryDays.min
    // MockStreamBuilder reads the topic name as a table, so the topic is the mutation table itself.
    val parentJoin = Builders.Join(
      left = Builders.Source.entities(
        query =
          Builders.Query(selects = Builders.Selects("user", "listing", "created_ts"), startPartition = startPartition),
        snapshotTable = s"$namespace.${inquirySchema.name}",
        mutationTable = s"$namespace.${inquiryMutationSchema.name}",
        mutationTopic = s"$namespace.${inquiryMutationSchema.name}"
      ),
      joinParts = Seq(Builders.JoinPart(groupBy = ratingGroupBy)),
      metaData = Builders.MetaData(name = "entity_left_parent_join", namespace = namespace, team = "chronon")
    )
    val chainingGroupBy = Builders.GroupBy(
      sources = Seq(
        Builders.Source.joinSource(
          parentJoin,
          Builders.Query(selects = Builders.Selects("user", "entity_left_parent_gb_rating_last"),
                         startPartition = startPartition,
                         timeColumn = joinSourceTimeColumn)
        )),
      keyColumns = Seq("user"),
      aggregations = Seq(
        Builders.Aggregation(operation = Operation.LAST_K,
                             argMap = Map("k" -> "10"),
                             inputColumn = "entity_left_parent_gb_rating_last",
                             windows = Seq(new Window(7, TimeUnit.DAYS)))
      ),
      metaData = Builders.MetaData(name = "chaining_entity_left_gb", namespace = namespace),
      accuracy = Accuracy.TEMPORAL
    )

    Builders.Join(
      left = Builders.Source.events(
        query = Builders.Query(selects = Builders.Selects("user", "ts"), startPartition = endDs),
        table = searchTable
      ),
      joinParts = Seq(Builders.JoinPart(groupBy = chainingGroupBy)),
      metaData = Builders.MetaData(name = "chaining_entity_left_join", namespace = namespace, team = "chronon")
    )
  }

  /**
    * The fetcher reads the row time of a stored mutation from the value and its mutation time from
    * the kv timestamp. The chained stream has to keep the two apart, so that what is served online
    * is ordered and windowed by the row time, as the batch upload is.
    *
    * The expected values are derived from the generated tables instead of taken from the offline
    * join as in the tests above: the offline backfill of the chained GroupBy reads the left side's
    * mutations without the parent join's columns, so it cannot compute the serving day.
    */
  def testFetchChainingEntityLeft(): Unit = {
    val namespace = "chaining_entity_left"
    val endDs = this.tableUtils.partitionSpec.before(today)
    val chainingJoinConf = generateEntityLeftChainingJoinData(namespace, endDs)
    val chainingGroupBy = chainingJoinConf.joinParts.get(0).groupBy
    assertTrue(chainingGroupBy.sources.get(0).getJoinSource.getJoin.getLeft.isSetEntities)

    implicit val executionContext: ExecutionContext = ExecutionContext.fromExecutor(Executors.newFixedThreadPool(1))
    implicit val tableUtils: TableUtils = TableUtils(spark)
    val kvStoreFunc = () => OnlineUtils.buildInMemoryKVStore("ChainingFetcherTest")
    val inMemoryKvStore = kvStoreFunc()
    val mockApi = new MockApi(kvStoreFunc, namespace)
    // The chained stream fetches the parent join per mutation, so the parent GroupBy must be served first.
    val parentJoin = chainingGroupBy.streamingSource.get.getJoinSource.getJoin
    parentJoin.joinParts.toScala.foreach(jp =>
      OnlineUtils.serve(tableUtils, inMemoryKvStore, kvStoreFunc, namespace, endDs, jp.groupBy, dropDsOnWrite = true))
    OnlineUtils.serve(tableUtils, inMemoryKvStore, kvStoreFunc, namespace, endDs, chainingGroupBy)
    new MetadataStore(inMemoryKvStore, timeoutMillis = 10000).putJoinConf(chainingJoinConf)

    // What the chained GroupBy aggregates: one rating per inquiry, the latest one of the inquired
    // listing. Inquiries from before the serving day come from the batch upload, which joins them
    // with the ratings as of the end of the batch; the ones on the serving day are streamed and
    // joined with the ratings as of their mutation time.
    val batchEndTs = tableUtils.partitionSpec.epochMillis(endDs)
    val ratings = tableUtils
      .sql(s"SELECT listing, ts, rating FROM $namespace.listing_ratings")
      .collect()
      .map(row => (row.getLong(0), row.getLong(1), row.getInt(2)))
    def ratingAt(listing: Long, ts: Long): Option[Int] =
      ratings
        .filter { case (ratedListing, ratedTs, _) => ratedListing == listing && ratedTs < ts }
        .sortBy(_._2)
        .lastOption
        .map(_._3)
    case class RatedInquiry(user: Long, createdTs: Long, mutationTs: Long, rating: Int)
    val ratedInquiries = tableUtils
      .sql(s"SELECT user, listing, created_ts, mutation_ts FROM $namespace.listing_inquiries_mutations")
      .collect()
      .flatMap { row =>
        val mutationTs = row.getLong(3)
        ratingAt(row.getLong(1), math.max(mutationTs, batchEndTs))
          .map(RatedInquiry(row.getLong(0), row.getLong(2), mutationTs, _))
      }
    // Every inquiry is within the 7 day window of every query, so the window cuts nothing off. The
    // batch upload always orders by the row time, `streamOrder` is the time streamed rows are ordered by.
    def lastRatings(user: Long, queryTs: Long, streamOrder: RatedInquiry => Long): Seq[Int] =
      ratedInquiries
        .filter(inquiry => inquiry.user == user && inquiry.mutationTs < queryTs)
        .sortBy(inquiry => if (inquiry.mutationTs < batchEndTs) -inquiry.createdTs else -streamOrder(inquiry))
        .take(10)
        .map(_.rating)
        .toSeq

    val queries = tableUtils
      .sql(s"SELECT user, ts FROM $namespace.user_searches WHERE ds = '$endDs'")
      .collect()
      .map(row => (row.getLong(0), row.getLong(1)))
    assertTrue("there should be queries on the serving day", queries.nonEmpty)
    val expected: Map[(Long, Long), Seq[Int]] = queries.map {
      case (user, ts) => (user, ts) -> lastRatings(user, ts, _.createdTs)
    }.toMap
    // the data has to tell the row time from the mutation time, or this test checks nothing
    assertTrue(
      "ordering by mutation time should give different ratings for some query",
      queries.exists { case (user, ts) => lastRatings(user, ts, _.mutationTs) != expected((user, ts)) }
    )

    val requests = queries.map {
      case (user, ts) => Request(chainingJoinConf.metaData.nameToFilePath, Map("user" -> Long.box(user)), Some(ts))
    }
    val feature = "chaining_entity_left_gb_entity_left_parent_gb_rating_last_last10_7d"
    val fetched: Map[(Long, Long), Seq[Int]] = FetcherTestUtil
      .joinResponses(spark, requests, mockApi)
      ._1
      .map { response =>
        val ratings = response.values.get
          .get(feature)
          .flatMap(Option(_))
          .map(_.asInstanceOf[java.util.List[Integer]].toScala.map(_.intValue()).toSeq)
          .getOrElse(Seq.empty)
        (response.request.keys("user").asInstanceOf[Long], response.request.atMillis.get) -> ratings
      }
      .toMap

    val mismatches = expected.filter { case (query, ratings) => !fetched.get(query).contains(ratings) }
    mismatches.take(10).foreach {
      case (query, ratings) => logger.info(s"query $query expected $ratings but fetched ${fetched.get(query)}")
    }
    assertEquals(s"${mismatches.size} of ${expected.size} queries differ", 0, mismatches.size)
  }

  /**
    * Without a row time the chained stream could only order and window mutations by their mutation
    * time, which the batch upload does not do. The left query selecting a time is not enough: the
    * batch upload reads the parent join through the join source query.
    */
  def testChainingEntityLeftRequiresRowTime(): Unit = {
    val namespace = "chaining_entity_left_no_row_time"
    val endDs = this.tableUtils.partitionSpec.before(today)
    val chainingJoinConf = generateEntityLeftChainingJoinData(namespace, endDs, joinSourceTimeColumn = null)
    val chainingGroupBy = chainingJoinConf.joinParts.get(0).groupBy
    val parentJoin = chainingGroupBy.streamingSource.get.getJoinSource.getJoin
    parentJoin.getLeft.getEntities.getQuery.setTimeColumn("created_ts")

    implicit val tableUtils: TableUtils = TableUtils(spark)
    val kvStoreFunc = () => OnlineUtils.buildInMemoryKVStore("ChainingFetcherTest")
    val inMemoryKvStore = kvStoreFunc()
    parentJoin.joinParts.toScala.foreach(jp =>
      OnlineUtils.serve(tableUtils, inMemoryKvStore, kvStoreFunc, namespace, endDs, jp.groupBy, dropDsOnWrite = true))
    inMemoryKvStore.create(ChrononMetadataKey)
    new MetadataStore(inMemoryKvStore, timeoutMillis = 10000).putJoinConf(parentJoin)

    val failure = intercept[IllegalArgumentException] {
      OnlineUtils.putStreamingNew(chainingGroupBy, endDs, namespace, kvStoreFunc, debug = false)(spark)
    }
    assertTrue(failure.getMessage, failure.getMessage.contains("has no row time"))
  }
}
