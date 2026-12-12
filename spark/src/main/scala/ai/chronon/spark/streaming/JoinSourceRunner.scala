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

package ai.chronon.spark.streaming

import ai.chronon.api
import ai.chronon.api.Extensions.{AggregationsOps, DerivationOps, GroupByOps, JoinOps, MetadataOps, QueryOps, SourceOps}
import ai.chronon.api._
import ai.chronon.online.Fetcher.{Request, ResponseWithContext}
import ai.chronon.online.KVStore.PutRequest
import ai.chronon.online._
import ai.chronon.spark.catalog.TableUtils
import ai.chronon.spark.{EncoderUtil, GenericRowHandler}
import com.google.gson.Gson
import org.apache.spark.api.java.function.{MapPartitionsFunction, VoidFunction2}
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.{DataStreamWriter, Trigger}
import org.apache.spark.sql.types.{BooleanType, LongType, StructField, StructType}
import org.apache.spark.sql.{DataFrame, Dataset, Encoder, Encoders, Row, SparkSession}
import org.slf4j.LoggerFactory
import ai.chronon.online.serde.{AvroConversions, SparkConversions}

import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneId, ZoneOffset}
import java.util.Base64
import java.util.concurrent.Semaphore
import java.{lang, util}
import scala.concurrent.duration.{Duration, DurationInt, MILLISECONDS}
import scala.concurrent.{Await, Future}
import scala.util.ScalaJavaConversions.{IteratorOps, JIteratorOps, ListOps, MapOps}
import scala.util.{Failure, Success, Try}

// micro batching destroys and re-creates these objects repeatedly through ForeachBatchWriter and MapFunction
// this allows for re-use
//
// Both builders run in executor tasks, where concurrent tasks of one micro-batch share a JVM. The
// double-checked lock (with @volatile) keeps them from each building their own Fetcher / KVStore,
// and its connection pool, which is what this cache exists to avoid.
object LocalIOCache {
  @volatile private var fetcher: Fetcher = null
  @volatile private var kvStore: KVStore = null
  @volatile private var inflightFetches: Semaphore = null
  @volatile var fetcherWarmedUp: Boolean = false

  def getOrSetFetcher(builderFunc: () => Fetcher): Fetcher = {
    if (fetcher == null) {
      synchronized {
        if (fetcher == null) {
          fetcher = builderFunc()
        }
      }
    }
    fetcher
  }

  def getOrSetKvStore(builderFunc: () => KVStore): KVStore = {
    if (kvStore == null) {
      synchronized {
        if (kvStore == null) {
          kvStore = builderFunc()
        }
      }
    }
    kvStore
  }

  // One permit pool per executor JVM, shared by every concurrent task of every micro-batch, so the
  // bound is on what this executor has outstanding against the fetch backends, not per task.
  def getOrSetInflightFetches(permits: Int): Semaphore = {
    if (inflightFetches == null) {
      synchronized {
        if (inflightFetches == null) {
          inflightFetches = new Semaphore(permits)
        }
      }
    }
    inflightFetches
  }
}

// What the driver needs to emit the batch-level metrics after writing per partition.
// writeLatencyMillis is -1 when no write was attempted (empty partition, or debug mode).
private[streaming] case class PartitionWriteSummary(rowCount: Long,
                                                    resultCount: Long,
                                                    successCount: Long,
                                                    writeLatencyMillis: Long)

private[streaming] object PartitionWriteSummary {
  val notAttempted: PartitionWriteSummary = PartitionWriteSummary(0, 0, 0, -1)
}

class JoinSourceRunner(groupByConf: api.GroupBy, conf: Map[String, String] = Map.empty, debug: Boolean, lagMillis: Int)(
    implicit
    session: SparkSession,
    apiImpl: Api)
    extends Serializable {
  @transient implicit lazy val logger = LoggerFactory.getLogger(getClass)

  val context: Metrics.Context = Metrics.Context(Metrics.Environment.GroupByStreaming, groupByConf)

  private val notificationTopic: Option[String] = PushModeConfig.resolveNotificationTopic(groupByConf, session)

  private case class Schemas(joinCodec: JoinCodec,
                             leftStreamSchema: StructType,
                             leftSourceSchema: StructType,
                             joinBaseValueSchema: StructType,
                             joinBaseSchema: StructType,
                             joinFullDerivedSchema: StructType,
                             joinOutputSchema: StructType,
                             joinSourceSchema: StructType,
                             joinBaseSchemaWithMetadata: StructType,
                             joinFullDerivedSchemaWithMetadata: StructType)
      extends Serializable

  val valueZSchema: api.StructType = groupByConf.dataModel match {
    case api.DataModel.Events   => servingInfoProxy.valueChrononSchema
    case api.DataModel.Entities => servingInfoProxy.mutationValueChrononSchema
  }
  // The time the upstream join is fetched at and the kv row is written at. For entities that is
  // the mutation time; the row time travels inside the value, see valueColumns.
  val eventTimeColumn: String = groupByConf.dataModel match {
    case api.DataModel.Entities => Constants.MutationTimeColumn
    case api.DataModel.Events   => Constants.TimeColumn
  }

  val keyColumns: Array[String] = groupByConf.keyColumns.toScala.toArray

  // Row time of an entity row, taken from where the batch upload takes it: the join source query,
  // either its time column or a `ts` it selects explicitly. It is read off the configuration and
  // not off the schema - a `ts` column that merely passes through (selected by the left query, say)
  // is not a row time anybody asked for, and the batch upload may not even see it.
  private lazy val entityRowTime: Option[(String, String)] = {
    val query = groupByConf.streamingSource.get.getJoinSource.query
    if (groupByConf.dataModel != api.DataModel.Entities) None
    else
      Option(query.timeColumn)
        .orElse(Option(query.selects).flatMap(selects => Option(selects.get(Constants.TimeColumn))))
        .map(Constants.TimeColumn -> _)
  }

  // A mutation is stored as its aggregation inputs followed by [ts, is_before]
  // (Constants.MutationAvroFields). The fetcher reads the row time from that `ts` slot and the
  // mutation time from the kv timestamp, so the slot has to hold the row time for windows and
  // time-ordered aggregations to agree with the batch upload and the non-chained streaming job.
  // Without a configured row time the mutation time stands in for it, which only aggregations that
  // do not look at the time can live with - see validateEntityRowTime.
  private lazy val valueColumns: Array[String] =
    groupByConf.dataModel match {
      case api.DataModel.Events => groupByConf.aggregationInputs
      case api.DataModel.Entities =>
        val rowTimeColumn = if (entityRowTime.isDefined) Constants.TimeColumn else Constants.MutationTimeColumn
        groupByConf.aggregationInputs ++ Seq(rowTimeColumn, Constants.ReversalColumn)
    }

  // Fails the job at startup instead of letting it serve values the batch upload disagrees with.
  private def validateEntityRowTime(joinSourceSchema: StructType): Unit =
    if (groupByConf.dataModel == api.DataModel.Entities) {
      val name = groupByConf.metaData.name
      val needsTimestamp = Option(groupByConf.getAggregations).exists(_.toScala.needsTimestamp)
      require(
        entityRowTime.isDefined || !needsTimestamp,
        s"GroupBy $name has windowed or time based aggregations (first, last, firstK, lastK) over a join source " +
          "with an entity left side, but its join source query has no row time. Set the time column of the join " +
          s"source query, or select `${Constants.TimeColumn}` in it."
      )
      entityRowTime.foreach {
        case (_, expression) =>
          val dataType = joinSourceSchema(Constants.TimeColumn).dataType
          require(
            dataType == LongType,
            s"The row time of GroupBy $name, `$expression`, is of type ${dataType.catalogString}. " +
              "It has to be a LONG of milliseconds since epoch."
          )
      }
    }

  private def getProp(prop: String, default: String) = session.conf.get(s"spark.chronon.stream.chain.${prop}", default)

  // when true, we will use the event time of the event to fetchJoin, otherwise we use the current time
  private val useEventTimeForQuery: Boolean = getProp("event_time_query", "true").toBoolean

  // this is the logical timestamp for a set of rows in a micro-batch
  // we will apply any delay based on this timestamp at this percentile
  private val timePercentile: Double = getProp("time_percentile", "0.95").toDouble

  // each micro-batch will be delayed by this amount of time
  // if the micro-batch is already delayed by more than this amount no delay will be added
  private val minimumQueryDelayMs: Int = getProp("query_delay_ms", "0").toInt

  // we will add this shift to the timestamp of the query before issuing fetchJoin
  // in theory this will cause online offline skew, but it is needed when timestamps of the events to join
  private val queryShiftMs: Int = getProp("query_shift_ms", "0").toInt

  // Micro batch interval - users can tune for lowering latency - or maximizing batch size
  private val microBatchIntervalMillis: Int = getProp("batch_interval_millis", "1000").toInt

  // Micro batch repartition size - when set to 0, we won't do the repartition
  private val microBatchRepartition: Int = getProp("batch_repartition", "0").toInt

  // Rows per chained fetch (base join and model transforms). 0 fetches each partition in one call,
  // so rows per fetch grow with lag; a positive value fixes them. See ChunkedFetch.
  private val fetchChunkSize: Int = getProp("fetch_chunk_size", "0").toInt

  // Chunk fetches outstanding per executor JVM across all its tasks. 0 leaves it unbounded. Only
  // applies when fetch_chunk_size is set. Sizing guide: executor cores * chunks a healthy backend
  // absorbs per task, then lower it until backend latency stays flat as the job catches up.
  private val maxInflightPerExecutor: Int = getProp("max_inflight_per_executor", "0").toInt

  // Warm-up: pre-initialize lazy components and JIT warm-up using real requests before real processing
  private val warmupEnabled: Boolean = getProp("warmup.enabled", "true").toBoolean
  private val warmupPoolSize: Int = getProp("warmup.pool_size", "4").toInt
  private val warmupRequestCount: Int = getProp("warmup.request_count", "10").toInt
  // Longer timeout for warm-up: absorbs cold-start cost (KV connections, CatalystUtil.session,
  // Janino codegen) which can exceed the normal 5s production timeout on first request.
  private val warmupTimeoutSeconds: Int = getProp("warmup.timeout_seconds", "60").toInt

  // Timeout for async chain operations (KV fetch and model transforms). Can be tuned when
  // external inference services have higher latency (e.g. large model backends).
  private val chainTimeoutMillis: Long = getProp("timeout_millis", "5000").toLong

  // Watchdog on the awaited KV write, not an SLA: nothing in Spark bounds a task's runtime, so a
  // future left pending would hang the micro-batch forever. Raise it if the KV client's own
  // timeout-and-retry budget approaches it - a lower bound turns slowness into task failures.
  private val putTimeoutMillis: Long = getProp("put_timeout_millis", "10000").toLong

  // Per-partition companion to the per-batch Metrics.Name.WriteLatencyMillis.
  private val PartitionWriteLatencyMillis = "partition.write.latency.millis"

  private case class PutRequestHelper(inputSchema: StructType) extends Serializable {
    @transient implicit lazy val logger = LoggerFactory.getLogger(getClass)
    private val keyIndices: Array[Int] = keyColumns.map(inputSchema.fieldIndex)
    private val valueIndices: Array[Int] = valueColumns.map(inputSchema.fieldIndex)
    private val tsIndex: Int = inputSchema.fieldIndex(eventTimeColumn)
    private val keySparkSchema: StructType = StructType(keyIndices.map(inputSchema))
    private val keySchema: api.StructType = SparkConversions.toChrononStruct("key", keySparkSchema)

    @transient private lazy val keyToBytes: Any => Array[Byte] =
      AvroConversions.encodeBytes(keySchema, GenericRowHandler.func)
    @transient private lazy val valueToBytes: Any => Array[Byte] =
      AvroConversions.encodeBytes(valueZSchema, GenericRowHandler.func)
    private val streamingDataset: String = groupByConf.streamingDataset

    def toPutRequest(input: Row): KVStore.PutRequest = {
      val keys = keyIndices.map(input.get)
      val values = valueIndices.map(input.get)

      context.distribution(Metrics.Name.PutKeyNullPercent, (keys.count(_ == null) * 100) / keys.length)
      context.distribution(Metrics.Name.PutValueNullPercent, (values.count(_ == null) * 100) / values.length)

      val ts = input.get(tsIndex).asInstanceOf[Long]
      val keyBytes = keyToBytes(keys)
      val valueBytes = valueToBytes(values)
      if (debug) {
        val gson = new Gson()
        val formatter = DateTimeFormatter.ISO_LOCAL_DATE_TIME.withZone(ZoneId.from(ZoneOffset.UTC))
        val pstFormatter = DateTimeFormatter.ISO_LOCAL_DATE_TIME.withZone(ZoneId.of("America/Los_Angeles"))
        logger.info(s"""
             |dataset: $streamingDataset
             |keys: ${gson.toJson(keys)}
             |values: ${gson.toJson(values)}
             |keyBytes: ${Base64.getEncoder.encodeToString(keyBytes)}
             |valueBytes: ${Base64.getEncoder.encodeToString(valueBytes)}
             |ts: $ts|  UTC: ${formatter.format(Instant.ofEpochMilli(ts))}| PST: ${pstFormatter.format(
          Instant.ofEpochMilli(ts))}
             |""".stripMargin)
      }
      KVStore.PutRequest(keyBytes, valueBytes, streamingDataset, Option(ts))
    }
  }

  def outputSchema(inputSchema: StructType, query: api.Query)(implicit session: SparkSession): StructType = {
    if (query.selects == null) {
      inputSchema
    } else {
      val allSelects = query.selects.toScala
      val selects = allSelects.map { case (name, expr) => s"(${expr.toLowerCase}) AS $name" }.toSeq
      session.createDataFrame(session.sparkContext.emptyRDD[Row], inputSchema).selectExpr(selects: _*).schema
    }
  }

  private def enrichQuery(query: Query, rowTime: Option[(String, String)]): Query = {
    val enrichedQuery = query.deepCopy()
    if (groupByConf.streamingSource.get.getJoinSource.getJoin.getLeft.isSetEntities) {
      enrichedQuery.selects.put(Constants.ReversalColumn, Constants.ReversalColumn)
      enrichedQuery.selects.put(Constants.MutationTimeColumn, Constants.MutationTimeColumn)
      rowTime.foreach { case (name, expr) => enrichedQuery.selects.putIfAbsent(name, expr) }
    } else if (query.isSetTimeColumn) {
      enrichedQuery.selects.put(Constants.TimeColumn, enrichedQuery.timeColumn)
    }
    enrichedQuery
  }

  private def buildSchemas(decoded: DataStream, reqColumns: Seq[String]): Schemas = {

    val leftSchema = StructType(
      decoded.df.schema
        .filter(field =>
          reqColumns
          // handle nested struct, only the parent struct is needed here
            .map(col => if (col.contains(".")) col.split("\\.")(0) else col)
            .contains(field.name))
        .toSet
        .toArray
    )

    val source = groupByConf.streamingSource
    assert(source.get.isSetJoinSource, s"No JoinSource found in the groupBy: ${groupByConf.metaData.name}")
    assert(source.isDefined, s"No streaming source present in the groupBy: ${groupByConf.metaData.name}")

    val joinSource: JoinSource = source.get.getJoinSource
    val left: Source = joinSource.getJoin.getLeft
    assert(left.topic != null, s"join source left side should have a topic")

    // for entities there is reversal and mutation column additionally
    val reversalField: StructField = StructField(Constants.ReversalColumn, BooleanType)
    val mutationTsField: StructField = StructField(Constants.MutationTimeColumn, LongType)
    val mutationFields: StructType = StructType(Seq(reversalField, mutationTsField))
    var leftStreamSchema: StructType = leftSchema
    if (left.isSetEntities) {
      leftStreamSchema = StructType((mutationFields ++ leftStreamSchema).distinct)
    }
    val leftSourceSchema: StructType =
      outputSchema(leftStreamSchema, enrichQuery(left.query, rowTime = None)) // apply same thing

    // joinSchema = leftSourceSchema ++ joinCodec.valueSchema
    val joinCodec: JoinCodec = apiImpl
      .buildFetcher(debug)
      .buildJoinCodec(
        joinSource.getJoin,
        refreshOnFail = false // immediately fails if the codec has partial error to avoid using stale codec
      )
      ._1

    val joinBaseValueSchema: StructType = SparkConversions.fromChrononSchema(joinCodec.baseValueSchema)
    val joinBaseSchema: StructType = StructType(leftSourceSchema ++ joinBaseValueSchema)
    val joinFullDerivedSchema: StructType = StructType(
      leftSourceSchema ++ SparkConversions.fromChrononSchema(joinCodec.fullDerivedSchema))
    val joinOutputSchema: StructType = StructType(
      leftSourceSchema ++ SparkConversions.fromChrononSchema(joinCodec.valueSchema))
    val joinSourceSchema: StructType =
      outputSchema(joinOutputSchema, enrichQuery(joinSource.query, entityRowTime))
    validateEntityRowTime(joinSourceSchema)

    // Metadata schema
    val chainingFetchTsSchema = StructType(
      Seq(StructField(Constants.ChainingRequestTs, LongType), StructField(Constants.ChainingFetchTs, LongType)))
    val joinBaseSchemaWithMetadata = StructType(joinBaseSchema ++ chainingFetchTsSchema)
    val joinFullDerivedSchemaWithMetadata = StructType(joinFullDerivedSchema ++ chainingFetchTsSchema)

    // GroupBy -> JoinSource (Join + outer_query)
    // Join ->
    //   Join.left -> (left.(table, mutation_stream, etc) + inner_query)
    logger.info(s"""
       |Schemas across chain of transformations
       |leftSchema:
       |  ${leftSchema.catalogString}
       |left stream Schema:
       |  ${leftStreamSchema.catalogString}
       |left schema after applying left query:
       |  ${leftSourceSchema.catalogString}
       |join base value schema:
       |  ${joinBaseValueSchema.catalogString}
       |join base schema:
       |  ${joinBaseSchema.catalogString}
       |join derived schema:
       |  ${joinFullDerivedSchema.catalogString}
       |join schema:
       |  ${joinOutputSchema.catalogString}
       |join schema after applying joinSource.query:
       |  ${joinSourceSchema.catalogString}
       |""".stripMargin)

    logger.info(s"""
                   |left columns ${leftSourceSchema.fieldNames.mkString(",")}
                   |reqColumns ${reqColumns.mkString(",")}
                   |Fetching upstream join to enrich the stream... Fetching lag time: $lagMillis
                   |""".stripMargin)

    Schemas(
      joinCodec,
      leftStreamSchema,
      leftSourceSchema,
      joinBaseValueSchema,
      joinBaseSchema,
      joinFullDerivedSchema,
      joinOutputSchema,
      joinSourceSchema,
      joinBaseSchemaWithMetadata,
      joinFullDerivedSchemaWithMetadata
    )
  }

  private def servingInfoProxy: GroupByServingInfoParsed =
    apiImpl.buildFetcher(debug).getGroupByServingInfo(groupByConf.getMetaData.getName).get

  private def decode(dataStream: DataStream): DataStream = {
    val streamDecoder = apiImpl.streamDecoder(servingInfoProxy)

    val df = dataStream.df
    val ingressContext = context.withSuffix("ingress")
    import session.implicits._
    implicit val structTypeEncoder: Encoder[Mutation] = Encoders.kryo[Mutation]
    val deserialized: Dataset[Mutation] = df
      .as[Array[Byte]]
      .mapPartitions { arrs =>
        // Aggregate per-partition: one increment() call per raw message multiplies the StatsD
        // packet count with message volume, so the executor's own JVM-wide UDP client sees more
        // loss the higher the load. The per-partition byte/row totals below go out as a single
        // count() per batch instead.
        var byteCount = 0L
        val mutations = arrs.map { arr =>
          byteCount += arr.length
          try {
            streamDecoder.decode(arr)
          } catch {
            case ex: Throwable =>
              logger.error(s"Error while decoding streaming events from stream: ${dataStream.topicInfo.name}", ex)
              ingressContext.incrementException(ex)
              null
          }
        }.toArray
        ingressContext.count(Metrics.Name.RowCount, mutations.length)
        ingressContext.count(Metrics.Name.Bytes, byteCount)
        mutations.iterator
      }
      .filter { mutation =>
        if (mutation == null) {
          false
        } else {
          lazy val bothNull = mutation.before != null && mutation.after != null
          lazy val bothSame = mutation.before sameElements mutation.after
          !bothNull || !bothSame
        }
      }
    val streamSchema = SparkConversions.fromChrononSchema(streamDecoder.schema)
    val streamSchemaEncoder = EncoderUtil(streamSchema)
    logger.info(s"""
         | streaming source: ${groupByConf.streamingSource.get}
         | streaming dataset: ${groupByConf.streamingDataset}
         | stream schema: ${streamSchema.catalogString}
         |""".stripMargin)

    val des = deserialized
      .flatMap { mutation =>
        Seq(mutation.after, mutation.before)
          .filter(_ != null)
          .map(SparkConversions.toSparkRow(_, streamDecoder.schema, GenericRowHandler.func).asInstanceOf[Row])
      }(streamSchemaEncoder)
      .map { row =>
        {
          // Report flattened row count metric
          ingressContext.withSuffix("flatten").increment(Metrics.Name.RowCount)
          row
        }
      }(streamSchemaEncoder)
    dataStream.copy(df = des)
  }

  private def internalStreamBuilder(streamType: String): StreamBuilder = {
    val suppliedBuilder = apiImpl.generateStreamBuilder(streamType)
    if (suppliedBuilder == null) {
      if (streamType == "kafka") {
        KafkaStreamBuilder
      } else {
        throw new RuntimeException(
          s"Couldn't access builder for type $streamType. Please implement one by overriding Api.generateStreamBuilder")
      }
    } else {
      suppliedBuilder
    }
  }

  private def buildStream(topic: TopicInfo): DataStream =
    internalStreamBuilder(topic.topicType).from(topic)(session, conf)

  def percentile(arr: Array[Long], p: Double): Option[Long] = {
    if (arr == null || arr.length == 0) return None
    val sorted = arr.sorted
    val k = math.ceil((sorted.length - 1) * p).toInt
    Some(sorted(k))
  }

  def repartition(stream: DataStream): DataStream = {
    if (microBatchRepartition <= 0) {
      stream
    } else {
      logger.info(s"Repartitioning stream to $microBatchRepartition partitions")
      val repartitioned = stream.df.repartition(microBatchRepartition)
      stream.copy(df = repartitioned)
    }
  }

  private def getOrCreateFetcher(): Fetcher = {
    LocalIOCache.getOrSetFetcher { () =>
      logger.info(s"Initializing Fetcher. ${System.currentTimeMillis()}")
      context.increment("chain.fetcher.init")
      apiImpl.buildFetcher(debug = debug)
    }
  }

  @transient private lazy implicit val chunkExecutionContext: scala.concurrent.ExecutionContext =
    FlexibleExecutionContext.buildExecutionContext

  private def inflightFetches: Option[Semaphore] =
    if (fetchChunkSize > 0 && maxInflightPerExecutor > 0)
      Some(LocalIOCache.getOrSetInflightFetches(maxInflightPerExecutor))
    else None

  private def fetchChunked[T, R](items: Seq[T])(fetch: Seq[T] => Future[Seq[R]]): Seq[R] =
    ChunkedFetch.run(items, fetchChunkSize, inflightFetches, chainTimeoutMillis)(fetch)

  private def warmupDriver(schemas: Schemas, joinSource: JoinSource): Unit = {
    if (!warmupEnabled) return
    val startMs = System.currentTimeMillis()
    logger.info("Starting driver-side warm-up for join derivations...")
    try {
      // 1. Force CatalystUtil.session (JVM singleton SparkSession, most expensive)
      CatalystUtil.session

      // 2. Initialize Fetcher + KV store
      val fetcher = getOrCreateFetcher()
      LocalIOCache.getOrSetKvStore { () => apiImpl.genKvStore }

      // 3. Pre-populate TTLCache: GroupByServingInfo for all join parts
      val joinRequestName = joinSource.join.metaData.getName.replaceFirst("\\.", "/")
      joinSource.join.joinPartOps.foreach { part =>
        fetcher.getGroupByServingInfo(part.groupBy.metaData.getName)
      }

      // 4. Pre-populate JoinCodec TTLCache
      fetcher.getJoinCodecs(joinRequestName)

      // 5. Force JoinCodec.deriveFunc to trigger PooledCatalystUtil creation + Catalyst codegen
      schemas.joinCodec.deriveFunc

      // 6. Pre-populate CatalystUtil pool beyond default initialSize=2
      if (warmupPoolSize > 2) {
        val derivationsScala = schemas.joinCodec.conf.derivationsScala
        if (
          derivationsScala != null && !derivationsScala.isEmpty &&
          !derivationsScala.areDerivationsRenameOnly
        ) {
          val pcu = DerivationUtils.buildCatalystUtil(derivationsScala,
                                                      schemas.joinCodec.keySchema,
                                                      schemas.joinCodec.baseValueSchema)
          pcu.warmup(warmupPoolSize)
        }
      }

      val elapsed = System.currentTimeMillis() - startMs
      logger.info(s"Driver-side warm-up completed in ${elapsed}ms")
      context.distribution("warmup.driver.latency_ms", elapsed)
    } catch {
      case ex: Throwable =>
        logger.warn(s"Driver-side warm-up failed (non-fatal): ${ex.getMessage}", ex)
        context.increment("warmup.driver.failure")
    }
  }

  private def arrayToRow(values: Any, schema: StructType): Row = {
    val genericRow = SparkConversions
      .toSparkRowSparkType(values, schema)
      .asInstanceOf[Row]

    // Attach schema to genericRow so that it can be used in the next stage of mapPartitions
    new GenericRowWithSchema(genericRow.toSeq.toArray, schema).asInstanceOf[Row]
  }

  private def enrichBaseJoin(leftSource: DataFrame,
                             joinRequestName: String,
                             joinSource: JoinSource,
                             schemas: Schemas): DataFrame = {
    leftSource.mapPartitions(
      new MapPartitionsFunction[Row, Row] {
        override def call(rows: util.Iterator[Row]): util.Iterator[Row] = {
          val shouldSample = Math.random() <= 0.1
          val fetcher = getOrCreateFetcher()

          // Convert left rows to fetcher requests
          val rowsScala = rows.toScala.toArray

          // Executor-side JIT warm-up
          if (warmupEnabled && !LocalIOCache.fetcherWarmedUp && rowsScala.nonEmpty) {
            val warmupRows = rowsScala.take(warmupRequestCount)
            val warmupRequests = warmupRows.map { row =>
              val keyMap = row.getValuesMap[AnyRef](schemas.leftSourceSchema.fieldNames)
              val eventTs = row.getAs[Long](eventTimeColumn)
              val ts = if (useEventTimeForQuery) Some(eventTs) else None
              Request(joinRequestName, keyMap, atMillis = ts.map(_ + queryShiftMs))
            }
            val warmupStartMs = System.currentTimeMillis()
            try {
              val warmupFuture = fetcher.fetchBaseJoin(warmupRequests, Option(joinSource.join))
              val warmupResponses = Await.result(warmupFuture, warmupTimeoutSeconds.seconds)

              val deriveFunc = schemas.joinCodec.deriveFunc
              warmupResponses.foreach { response =>
                try { deriveFunc(response.request.keys, response.baseValues) }
                catch { case _: Throwable => }
              }

              logger.info(
                s"Executor-side warm-up complete with ${warmupRows.length} requests in " +
                  s"${System.currentTimeMillis() - warmupStartMs}ms")
              context.distribution("warmup.executor.latency_ms", System.currentTimeMillis() - warmupStartMs)
            } catch {
              case ex: Throwable =>
                logger.warn(s"Executor-side warm-up failed (non-fatal): ${ex.getMessage}", ex)
                context.increment("warmup.executor.failure")
                try { schemas.joinCodec.deriveFunc }
                catch { case _: Throwable => }
            }
            LocalIOCache.fetcherWarmedUp = true
          }

          val requests = rowsScala.map { row =>
            val keyMap = row.getValuesMap[AnyRef](schemas.leftSourceSchema.fieldNames)
            val eventTs = row.getAs[Long](eventTimeColumn)
            context.distribution(Metrics.Name.LagMillis, System.currentTimeMillis() - eventTs)
            val ts = if (useEventTimeForQuery) Some(eventTs) else None
            Request(joinRequestName, keyMap, atMillis = ts.map(_ + queryShiftMs))
          }

          if (requests.length > 0) {
            context.distribution(Metrics.Name.ChainRequestBatchSize, requests.length)
          }

          // Apply micro batch query delay if necessary
          val microBatchTimestamp = percentile(rowsScala.map(_.getAs[Long](eventTimeColumn)), timePercentile)
          if (microBatchTimestamp.isDefined) {
            val microBatchLag = System.currentTimeMillis() - microBatchTimestamp.get
            context.distribution(Metrics.Name.BatchLagMillis, microBatchLag)

            if (minimumQueryDelayMs > 0 && microBatchLag >= 0 && microBatchLag < minimumQueryDelayMs) {
              val sleepMillis = minimumQueryDelayMs - microBatchLag
              Thread.sleep(sleepMillis)
              context.distribution(Metrics.Name.QueryDelaySleepMillis, sleepMillis)
            }
          }

          // Debug print payload for requests
          if (debug && shouldSample) {
            var logMessage = s"\nShowing all ${requests.length} requests:\n"
            requests.zipWithIndex.foreach {
              case (request, index) =>
                logMessage +=
                  s"""request ${index}
                     |payload: ${request.keys}
                     |ts: ${request.atMillis}
                     |""".stripMargin
            }
            logger.info(logMessage)
          }

          // this might be potentially slower, but spark doesn't work when the internal derivation functionality triggers
          // its own spark session, or when it passes around objects
          val responses = fetchChunked(requests.toSeq) { chunk =>
            fetcher.fetchBaseJoin(chunk, Option(joinSource.join))
          }

          // debug print payload for requests and responses
          if (debug && shouldSample) {
            logger.info(s"Request count: ${requests.length} Response count: ${responses.length}")
            var logMessage = s"\n Showing all ${responses.length} base responses:\n"
            responses.zipWithIndex.foreach {
              case (response, index) =>
                logMessage +=
                  s"""response ${index}
                     |ts: ${response.request.atMillis}
                     |request payload: ${response.request.keys}
                     |base response payload: ${response.baseValues}
                     |""".stripMargin
            }
            logger.info(logMessage)
          }

          // convert to spark rows, appended with fetch start ts
          responses.iterator.map { response =>
            val baseValuesMap = response.request.keys ++ response.baseValues
            val baseValues = schemas.joinBaseSchema.fieldNames.map(f => baseValuesMap.getOrElse(f, null))

            // Attach request_ts and fetch_start_ts as metadata for logging/instrumentation purpose
            val metaData: Array[Any] = Array(response.request.atMillis.orNull, response.requestStartTs)
            val baseValuesWithMetadata = baseValues ++ metaData
            val row = arrayToRow(baseValuesWithMetadata, schemas.joinBaseSchemaWithMetadata)

            // Instrumentation
            val eventTs = row.getAs[Long](eventTimeColumn)
            context.distribution(Metrics.Name.FetchBaseJoinLagMillis, System.currentTimeMillis() - eventTs)

            row
          }.toJava
        }
      },
      EncoderUtil(schemas.joinBaseSchemaWithMetadata)
    )
  }

  private def enrichModelTransforms(
      derived: DataFrame,
      joinRequestName: String,
      joinSource: JoinSource,
      schemas: Schemas
  ): DataFrame = {
    derived.mapPartitions(
      new MapPartitionsFunction[Row, Row] {
        override def call(rows: util.Iterator[Row]): util.Iterator[Row] = {
          val shouldSample = Math.random() <= 0.1
          val ctx = Metrics.Context(Metrics.Environment.JoinFetching, join = joinSource.join)
          val fetcher = getOrCreateFetcher()

          // Convert derived rows to fetcher responses with context
          val rowsScala = rows.toScala.toArray
          val derivedValues = rowsScala.map {
            row =>
              val keyMap = row.getValuesMap[AnyRef](schemas.leftSourceSchema.fieldNames)
              val atMillis = Option(row.getAs[Long](Constants.ChainingRequestTs))
              val request = Request(joinRequestName, keys = keyMap, atMillis = atMillis)
              val requestStartTs = row.getAs[Long](Constants.ChainingFetchTs) // must be non null
              val baseValuesMap = row.getValuesMap[AnyRef](schemas.joinBaseSchema.fieldNames)
              val derivedValuesMap = row.getValuesMap[AnyRef](schemas.joinFullDerivedSchema.fieldNames)
              ResponseWithContext(request,
                                  ctx,
                                  requestStartTs,
                                  baseValuesMap,
                                  Some(derivedValuesMap),
                                  joinCodec = Some(schemas.joinCodec))
          }

          if (derivedValues.nonEmpty) {
            ctx.distribution(Metrics.Name.ChainRequestBatchSize, derivedValues.length)
          }

          // Apply model transforms if necessary and then logging
          val responses = fetchChunked(derivedValues.toSeq) { chunk =>
            fetcher.instrumentAndLog(fetcher.fetchModelTransforms(Future.successful(chunk)))
          }

          // debug print payload for requests and responses
          if (debug && shouldSample) {
            logger.info(s"Final response count: ${responses.length}")
            var logMessage = s"\n Showing all ${responses.length} base responses:\n"
            responses.zipWithIndex.foreach {
              case (response, index) =>
                logMessage +=
                  s"""response ${index}
                     |ts: ${response.request.atMillis}
                     |request payload: ${response.request.keys}
                     |base response payload: ${response.values}
                     |""".stripMargin
            }
            logger.info(logMessage)
          }

          responses.iterator.map { response =>
            val valuesMap = response.request.keys ++ response.values.get
            val values = schemas.joinOutputSchema.fieldNames.map(f => valuesMap.getOrElse(f, null))
            val row = arrayToRow(values, schemas.joinOutputSchema)

            // Instrumentation
            val eventTs = row.getAs[Long](eventTimeColumn)
            ctx.distribution(Metrics.Name.FetchJoinLagMillis, System.currentTimeMillis() - eventTs)

            row
          }.toJava
        }
      },
      EncoderUtil(schemas.joinOutputSchema)
    )
  }

  private def applyQuery(df: DataFrame,
                         query: api.Query,
                         decoded: DataStream,
                         viewSuffix: String,
                         rowTime: Option[(String, String)]): DataFrame = {
    val queryParts = groupByConf.buildQueryParts(query)
    logger.info(s"""
                   |decoded schema: ${decoded.df.schema.catalogString}
                   |queryParts: $queryParts
                   |df schema: ${df.schema.prettyJson}
                   |""".stripMargin)

    // Use flat SQL (temp-view + session.sql) so that wheres evaluate against the pre-select input
    // schema — consistent with offline backfill and non-JoinSource streaming. The two-stage
    // selectExpr→filter approach previously used here allowed wheres to reference aliases from
    // selects, which is not valid SQL and caused silent training-serving skew.
    val viewName = s"${groupByConf.metaData.cleanName}_$viewSuffix"
    df.createOrReplaceTempView(viewName)

    val timeColumn = Option(query.timeColumn).getOrElse(Constants.TimeColumn)
    val fillIfAbsent = groupByConf.dataModel match {
      case DataModel.Entities =>
        Map(Constants.ReversalColumn -> Constants.ReversalColumn,
            Constants.MutationTimeColumn -> Constants.MutationTimeColumn) ++ rowTime
      case DataModel.Events => Map(Constants.TimeColumn -> timeColumn)
    }

    val sql = api.QueryUtils.build(
      selects = Option(query.getQuerySelects).orNull,
      from = viewName,
      wheres = queryParts.wheres,
      fillIfAbsent = fillIfAbsent
    )
    logger.info(s"applyQuery SQL for $viewName:\n$sql")
    session.sql(sql)
  }

  private def writeToKVStore(
      joinSourceDf: DataFrame
  ): DataStreamWriter[Row] = {
    val writer = joinSourceDf.writeStream
      .outputMode("append")
      .trigger(Trigger.ProcessingTime(microBatchIntervalMillis))
    val putRequestHelper = PutRequestHelper(joinSourceDf.schema)

    // Per-row metrics are emitted once per row of a micro-batch, so the number of messages one
    // batch hands to the JVM-wide StatsD client grows with traffic. Cap the messages instead of the
    // fraction of rows: pick the sample rate so that roughly `cap` rows are emitted regardless of
    // batch size, and never sample more than the default rate. The rate is carried in each message,
    // so the backend still reconstructs count and sum.
    //
    // The cap is a per-batch budget, and each partition emits on its own executor, so the caller
    // divides it by the partition count before passing it in here.
    //
    // FreshnessMillis is left uncapped - its percentiles are actively alerted on, and reducing the
    // sample count for it would make those percentiles noisier during large batches. Key and value
    // sizes are near-constant for a given GroupBy, so they can afford a much smaller sample budget.
    def batchSampleRate(cap: Int, batchSize: Int): Double =
      if (batchSize <= 0) Metrics.Context.sampleRate
      else math.min(Metrics.Context.sampleRate, cap.toDouble / batchSize)

    val bytesSampleCap = 10

    def emitRequestMetric(request: PutRequest, context: Metrics.Context, bytesRate: Double): Unit = {
      request.tsMillis.foreach { ts: Long =>
        context.distribution(Metrics.Name.FreshnessMillis, System.currentTimeMillis() - ts)
        context.distribution(Metrics.Name.ValueBytes, request.valueBytes.length, bytesRate)
        context.distribution(Metrics.Name.KeyBytes, request.keyBytes.length, bytesRate)
      }
    }

    // Encodes and writes one partition on its own executor, emitting the per-row metrics there.
    // The returned summary lets the caller emit the batch-level metrics from the driver.
    def writePartition(rows: Iterator[Row], bytesCap: Int): PartitionWriteSummary = {
      val kvStore = LocalIOCache.getOrSetKvStore { () => apiImpl.genKvStore }
      val putRequests = rows.map(putRequestHelper.toPutRequest).toArray
      if (debug) {
        logger.info(s" Partition size to write to kv store: ${putRequests.length}")
        PartitionWriteSummary.notAttempted
      } else if (putRequests.isEmpty) {
        PartitionWriteSummary.notAttempted
      } else {
        val egressCtx = context.withSuffix("egress")
        val bytesRate = batchSampleRate(bytesCap, putRequests.length)
        putRequests.foreach(request => emitRequestMetric(request, egressCtx, bytesRate))

        // Report kvStore metrics
        val kvContext = egressCtx.withSuffix("put")
        val writeStartMillis = System.currentTimeMillis()
        val writeFuture = notificationTopic match {
          case Some(topic) =>
            kvStore.multiPutWithNotification(putRequests, topic)
          case None =>
            kvStore.multiPut(putRequests)
        }
        // Awaiting gives Structured Streaming real backpressure; the driver-side version never
        // waited, so batch duration ignored KV latency and in-flight writes piled up unbounded. It
        // buys no failure propagation from an implementation that reports per-request failures
        // in-band through Seq[Boolean] rather than failing the future.
        Try(Await.result(writeFuture, Duration(putTimeoutMillis, MILLISECONDS))) match {
          case Success(results) =>
            val writeLatencyMillis = System.currentTimeMillis() - writeStartMillis
            // Per-write percentiles, hidden by the caller's per-batch max. Names a straggler.
            kvContext.distribution(PartitionWriteLatencyMillis, writeLatencyMillis)
            val successCount = results.count(identity)
            PartitionWriteSummary(rowCount = putRequests.count(_.tsMillis.isDefined),
                                  resultCount = results.size,
                                  successCount = successCount,
                                  writeLatencyMillis = writeLatencyMillis)
          case Failure(exception) =>
            kvContext.incrementException(exception)
            throw exception
        }
      }
    }

    // Write from the executors, one task per partition. Collecting to the driver made this a
    // single-threaded funnel - Avro encoding, per-row metrics and the KV write all in one
    // foreachBatch thread - so executor count could not raise write throughput. It now scales with
    // the partition count of the incoming stream (spark.chronon.stream.chain.batch_repartition).
    writer.foreachBatch {
      new VoidFunction2[DataFrame, java.lang.Long] {
        override def call(df: DataFrame, l: lang.Long): Unit = {
          // Dataset.rdd is a lazy val that mapPartitions reuses: no extra job, no re-planning.
          // The sampling caps are per-batch budgets, split across the partitions that emit them.
          val rdd = df.rdd
          val partitionCount = math.max(rdd.getNumPartitions, 1)
          val partitionBytesSampleCap = math.max(bytesSampleCap / partitionCount, 1)

          // Four longs per partition, so aggregating on the driver costs a negligible collect and
          // keeps the batch-level metrics below exactly as they were before parallelizing.
          val summaries = rdd
            .mapPartitions(rows => Iterator(writePartition(rows, partitionBytesSampleCap)))
            .collect()

          if (!debug) {
            val egressCtx = context.withSuffix("egress")
            val kvContext = egressCtx.withSuffix("put")

            // Plain sums, emitted once per batch: the JVM-wide StatsD client has no client-side
            // aggregation, so per-row emission floods the one queue it drains to a UDP socket.
            egressCtx.count(Metrics.Name.RowCount, summaries.map(_.rowCount).sum)

            val resultCount = summaries.map(_.resultCount).sum
            val successCount = summaries.map(_.successCount).sum
            if (successCount > 0) kvContext.count("success", successCount)
            if (successCount < resultCount) kvContext.count("failure", resultCount - successCount)

            // Max over the partitions that wrote - closest analogue of the old whole-batch number,
            // and lower than it, since each write now carries a fraction of the rows.
            val writeLatencies = summaries.map(_.writeLatencyMillis).filter(_ >= 0)
            if (writeLatencies.nonEmpty)
              kvContext.distribution(Metrics.Name.WriteLatencyMillis, writeLatencies.max)
          }
        }
      }
    }
  }

  def chainedStreamingQuery: DataStreamWriter[Row] = {
    val joinSource = groupByConf.streamingSource.get.getJoinSource

    joinSource.join.setups.foreach(session.sql)
    groupByConf.setups.foreach(session.sql)

    val left = joinSource.join.left
    val topic = TopicInfo.parse(left.topic)

    val stream = buildStream(topic)
    val decoded = decode(repartition(stream))

    val leftStreamingQuery = groupByConf.buildLeftStreamingQuery(left.query, decoded.df.schema.fieldNames.toSeq)

    val leftSource: Dataset[Row] = applyQuery(decoded.df, left.query, decoded, "left", rowTime = None)
    // key format joins/<team>/join_name
    val joinRequestName = joinSource.join.metaData.getName.replaceFirst("\\.", "/")
    logger.info(s"Upstream join request name: $joinRequestName")

    val tableUtils = TableUtils(session)
    // the decoded schema is in lower case
    val reqColumns = tableUtils.getColumnsFromQuery(leftStreamingQuery).map(_.toLowerCase).toSet.toSeq

    // Build schemas for each stages of the chaining transformation
    val schemas = buildSchemas(decoded, reqColumns)

    // Driver-side warm-up: pre-initialize CatalystUtil, TTLCaches, and derivation codegen
    warmupDriver(schemas, joinSource)

    // Enrich each left source rows with base columns (pre-derivations) of the join source
    val enrichedBase = enrichBaseJoin(
      leftSource,
      joinRequestName,
      joinSource,
      schemas
    )

    // Apply derivations on top of the base columns
    val derived = DerivationUtils
      .applyDerivation(
        joinSource.join,
        enrichedBase,
        schemas.joinBaseValueSchema.fieldNames,
        schemas.leftSourceSchema.fieldNames,
        includeAllBase = true // preserve all base columns for join logging purpose
      )
      .select(schemas.joinFullDerivedSchemaWithMetadata.fieldNames.map(col): _*)

    // Apply model transformations on top of the derived columns if necessary
    val enriched = enrichModelTransforms(
      derived,
      joinRequestName,
      joinSource,
      schemas
    )

    // Map to downstream chained GroupBy's inputs and write to KVStore
    writeToKVStore(applyQuery(enriched, joinSource.query, decoded, "joinsource", entityRowTime))
  }
}
