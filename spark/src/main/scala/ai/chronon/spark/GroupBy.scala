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

package ai.chronon.spark

import ai.chronon.aggregator.base.TimeTuple
import ai.chronon.aggregator.row.RowAggregator
import ai.chronon.aggregator.windowing.HopsAggregator.HopIr
import ai.chronon.aggregator.windowing._
import ai.chronon.api
import ai.chronon.api.DataModel.{Entities, Events}
import ai.chronon.api.Extensions._
import ai.chronon.api.{Accuracy, Constants, DataModel, ParametricMacro, TimeUnit, Window}
import ai.chronon.online.serde.{RowWrapper, SparkConversions}
import ai.chronon.spark.Extensions._
import ai.chronon.spark.catalog.TableUtils
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{AnalysisException, DataFrame, Row, SparkSession}
import org.apache.spark.util.sketch.BloomFilter
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters._

import java.util
import scala.collection.{Seq, mutable}
import scala.util.ScalaJavaConversions.{JListOps, ListOps, MapOps}

class GroupBy(val aggregations: Seq[api.Aggregation],
              val keyColumns: Seq[String],
              val inputDf: DataFrame,
              val mutationDfFn: () => DataFrame = null,
              skewFilter: Option[String] = None,
              finalize: Boolean = true)
    extends Serializable {
  @transient lazy val logger = LoggerFactory.getLogger(getClass)

  protected[spark] val tsIndex: Int = inputDf.schema.fieldNames.indexOf(Constants.TimeColumn)
  protected val selectedSchema: Array[(String, api.DataType)] = SparkConversions.toChrononSchema(inputDf.schema)
  implicit private val tableUtils = TableUtils(inputDf.sparkSession)
  val keySchema: StructType = StructType(keyColumns.map(inputDf.schema.apply).toArray)
  implicit val sparkSession: SparkSession = inputDf.sparkSession
  // distinct inputs to aggregations - post projection types that needs to match with
  // streaming's post projection types etc.,
  val preAggSchema: StructType = if (aggregations != null) {
    StructType(
      aggregations
        .flatMap(agg =>
          Option(agg.buckets)
            .map(_.toScala)
            .getOrElse(Seq.empty[String]) :+
            agg.inputColumn)
        .distinct
        .map(inputDf.schema.apply)
        .toSeq)
  } else {
    val values = inputDf.schema
      .map(_.name)
      .filterNot((keyColumns ++ Constants.ReservedColumns(tableUtils.partitionColumn)).contains)
    val valuesIndices = values.map(inputDf.schema.fieldIndex).toArray
    StructType(valuesIndices.map(inputDf.schema))
  }

  lazy val outputSchema: api.StructType = {
    val columns = if (aggregations != null) {
      windowAggregator.outputSchema
    } else {
      SparkConversions.toChrononSchema(preAggSchema)
    }
    api.StructType("", columns.map(tup => api.StructField(tup._1, tup._2)))
  }

  lazy val aggregationParts = aggregations.flatMap(_.unpack)

  lazy val columnAggregators = (new RowAggregator(selectedSchema, aggregationParts)).columnAggregators

  //should be only used when aggregations != null
  lazy val aggPartWithSchema = aggregationParts.zip(columnAggregators.map(_.outputType))

  lazy val postAggSchema: StructType = {
    val valueChrononSchema = if (finalize) {
      windowAggregator.outputSchema
    } else {
      windowAggregator.irSchema
    }
    SparkConversions.fromChrononSchema(valueChrononSchema)
  }

  @transient lazy val flattenedAgg: RowAggregator =
    new RowAggregator(selectedSchema, aggregations.flatMap(_.unWindowed))

  // The incremental column name drops the window suffix, so aggregations differing only by window
  // collapse to one column with identical IR values (e.g. SUM(price,7d)/SUM(price,30d) -> price_sum).
  // Keep the first occurrence of each name; the read path looks up by name and maps them all back.
  lazy val uniqueIncrementalIndices: Array[Int] = {
    val seen = mutable.HashSet.empty[String]
    flattenedAgg.incrementalOutputSchema.zipWithIndex.collect {
      case ((name, _), idx) if seen.add(name) => idx
    }
  }
  lazy val incrementalSchema: Array[(String, api.DataType)] =
    uniqueIncrementalIndices.map(flattenedAgg.incrementalOutputSchema)

  @transient
  protected[spark] lazy val windowAggregator: RowAggregator =
    new RowAggregator(selectedSchema, aggregations.flatMap(_.unpack))

  def snapshotEntitiesBase: RDD[(Array[Any], Array[Any])] = {
    val keys = (keyColumns :+ tableUtils.partitionColumn).toArray
    val keyBuilder = FastHashing.generateKeyBuilder(keys, inputDf.schema)
    val (preppedInputDf, irUpdateFunc) = if (aggregations.hasWindows) {
      val partitionTs = "ds_ts"
      val inputWithPartitionTs = inputDf.withPartitionBasedTimestamp(partitionTs)
      val partitionTsIndex = inputWithPartitionTs.schema.fieldIndex(partitionTs)
      val updateFunc = (ir: Array[Any], row: Row) => {
        // update when ts < tsOf(ds + 1)
        windowAggregator.updateWindowed(ir,
                                        SparkConversions.toChrononRow(row, tsIndex),
                                        row.getLong(partitionTsIndex) + tableUtils.partitionSpec.spanMillis)

        ir
      }
      inputWithPartitionTs -> updateFunc
    } else {
      val updateFunc = (ir: Array[Any], row: Row) => {
        windowAggregator.update(ir, SparkConversions.toChrononRow(row, tsIndex))
        ir
      }
      inputDf -> updateFunc
    }

    logger.info(s"""
        |Prepped input schema
        |${preppedInputDf.schema.pretty}
        |""".stripMargin)

    tableUtils
      .preAggRepartition(preppedInputDf)
      .rdd
      .keyBy(keyBuilder)
      .aggregateByKey(windowAggregator.init)(seqOp = irUpdateFunc, combOp = windowAggregator.merge)
      .map { case (keyWithHash, ir) => keyWithHash.data -> normalizeOrFinalize(ir) }
  }

  def snapshotEntities: DataFrame =
    if (aggregations == null || aggregations.isEmpty) {
      inputDf
    } else {
      toDf(snapshotEntitiesBase, Seq(tableUtils.partitionColumn -> StringType))
    }

  def snapshotEventsBase(partitionRange: PartitionRange,
                         resolution: Resolution = DailyResolution): RDD[(Array[Any], Array[Any])] = {
    val endTimes: Array[Long] = partitionRange.toTimePoints
    // add 1 day to the end times to include data [ds 00:00:00.000, ds + 1 00:00:00.000)
    val shiftedEndTimes = endTimes.map(_ + tableUtils.partitionSpec.spanMillis)
    val sawtoothAggregator = new SawtoothAggregator(aggregations, selectedSchema, resolution)
    val hops = hopsAggregate(endTimes.min, resolution)

    hops
      .flatMap {
        case (keys, hopsArrays) =>
          // filter out if the all the irs are nulls
          val irs = sawtoothAggregator.computeWindows(hopsArrays, shiftedEndTimes)
          irs.indices.flatMap { i =>
            val result = normalizeOrFinalize(irs(i))
            if (result.forall(_ == null)) None
            else Some((keys.data :+ tableUtils.partitionSpec.at(endTimes(i)), result))
          }
      }
  }

  // Calculate snapshot accurate windows for ALL keys at pre-defined "endTimes"
  // At this time, we hardcode the resolution to Daily, but it is straight forward to support
  // hourly resolution.
  def snapshotEvents(partitionRange: PartitionRange): DataFrame =
    toDf(snapshotEventsBase(partitionRange), Seq((tableUtils.partitionColumn, StringType)))

  /**
    * Support for entities with mutations.
    * Three way join between:
    *   Queries: grouped by key and dsOf[ts]
    *   Snapshot[InputDf]: Grouped by key and ds providing a FinalBatchIR to be extended.
    *   Mutations[MutationDf]: Grouped by key and dsOf[MutationTs] providing an array of updates/deletes to be done
    * With this process the components (end of day batchIr + day's mutations + day's queries -> output)
    */
  def temporalEntities(queriesUnfilteredDf: DataFrame, resolution: Resolution = FiveMinuteResolution): DataFrame = {

    // Add extra column to the queries and generate the key hash.
    val queriesDf = queriesUnfilteredDf.removeNulls(keyColumns)
    val timeBasedPartitionColumn = "ds_of_ts"
    val queriesWithTimeBasedPartition = queriesDf.withTimeBasedColumn(timeBasedPartitionColumn)

    val queriesKeyHashFx = FastHashing.generateKeyBuilder(keyColumns.toArray, queriesWithTimeBasedPartition.schema)
    val timeBasedPartitionIndex = queriesWithTimeBasedPartition.schema.fieldIndex(timeBasedPartitionColumn)
    val timeIndex = queriesWithTimeBasedPartition.schema.fieldIndex(Constants.TimeColumn)
    val partitionIndex = queriesWithTimeBasedPartition.schema.fieldIndex(tableUtils.partitionColumn)

    // queries by key & ds_of_ts
    val queriesByKeys = queriesWithTimeBasedPartition.rdd
      .map { row =>
        val ts = row.getLong(timeIndex)
        val partition = row.getString(partitionIndex)
        (
          (queriesKeyHashFx(row), row.getString(timeBasedPartitionIndex)),
          TimeTuple.make(ts, partition)
        )
      }
      .groupByKey()
      .mapValues { _.toArray.uniqSort(TimeTuple) }

    // Snapshot data needs to be shifted. We need to extract the end state of the IR by EOD before mutations.
    // Since partition data for <ds> contains all history up to and including <ds>, we need to join with the previous ds.
    // This is the same as the code for snapshot entities. Define behavior for aggregateByKey.
    val shiftedColumnName = "end_of_day_ds"
    val shiftedColumnNameTs = "end_of_day_ts"
    val expandedInputDf = inputDf
      .withShiftedPartition(shiftedColumnName)
      .withPartitionBasedTimestamp(shiftedColumnNameTs, shiftedColumnName)
    val shiftedColumnIndex = expandedInputDf.schema.fieldIndex(shiftedColumnName)
    val shiftedColumnIndexTs = expandedInputDf.schema.fieldIndex(shiftedColumnNameTs)
    val snapshotKeyHashFx = FastHashing.generateKeyBuilder(keyColumns.toArray, expandedInputDf.schema)
    val sawtoothAggregator =
      new SawtoothMutationAggregator(aggregations, SparkConversions.toChrononSchema(expandedInputDf.schema), resolution)
    val updateFunc = (ir: BatchIr, row: Row) => {
      sawtoothAggregator.update(row.getLong(shiftedColumnIndexTs), ir, SparkConversions.toChrononRow(row, tsIndex))
      ir
    }

    // end of day IR
    val snapshotByKeys = expandedInputDf.rdd
      .keyBy(row => (snapshotKeyHashFx(row), row.getString(shiftedColumnIndex)))
      .aggregateByKey(sawtoothAggregator.init)(seqOp = updateFunc, combOp = sawtoothAggregator.merge)
      .mapValues(sawtoothAggregator.finalizeSnapshot)

    // Preprocess for mutations: Add a ds of mutation ts column, collect sorted mutations by keys and ds of mutation.
    val mutationDf = Option(mutationDfFn).map(_.apply()).orNull
    require(
      mutationDf != null,
      "A TEMPORAL GroupBy on entities can't be backfilled point in time without mutation data, and none is available."
    )
    val mutationsTsIndex = mutationDf.schema.fieldIndex(Constants.MutationTimeColumn)
    val mTsIndex = mutationDf.schema.fieldIndex(Constants.TimeColumn)
    val mutationsReversalIndex = mutationDf.schema.fieldIndex(Constants.ReversalColumn)
    val mutationsHashFx = FastHashing.generateKeyBuilder(keyColumns.toArray, mutationDf.schema)
    val mutationPartitionIndex = mutationDf.schema.fieldIndex(tableUtils.partitionColumn)

    //mutations by ds, sorted
    val mutationsByKeys: RDD[((KeyWithHash, String), Array[api.Row])] = mutationDf.rdd
      .map { row =>
        (
          (mutationsHashFx(row), row.getString(mutationPartitionIndex)),
          row
        )
      }
      .groupByKey()
      .mapValues(_.map(SparkConversions.toChrononRow(_, mTsIndex, mutationsReversalIndex, mutationsTsIndex)).toBuffer
        .sortWith(_.mutationTs < _.mutationTs)
        .toArray)

    // Having the final IR of previous day + mutations (if any), build the array of finalized IR for each query.
    val queryValuesRDD = queriesByKeys
      .leftOuterJoin(snapshotByKeys)
      .leftOuterJoin(mutationsByKeys)
      .map {
        case ((keyWithHash: KeyWithHash, ds: String), ((timeQueries, eodIr), dayMutations)) =>
          val sortedQueries = timeQueries.map { TimeTuple.getTs }
          val finalizedEodIr = eodIr.orNull

          val irs = sawtoothAggregator.lambdaAggregateIrMany(tableUtils.partitionSpec.epochMillis(ds),
                                                             finalizedEodIr,
                                                             dayMutations.orNull,
                                                             sortedQueries)
          ((keyWithHash, ds), (timeQueries, sortedQueries.indices.map(i => normalizeOrFinalize(irs(i)))))
      }

    val outputRdd = queryValuesRDD
      .flatMap {
        case ((keyHasher, _), (queriesTimeTuple, finalizedAggregations)) =>
          val queries = queriesTimeTuple.map { TimeTuple.getTs }
          queries.indices.map { idx =>
            (keyHasher.data ++ queriesTimeTuple(idx).toArray, finalizedAggregations(idx))
          }
      }
    toDf(outputRdd, Seq(Constants.TimeColumn -> LongType, tableUtils.partitionColumn -> StringType))
  }

  // Use another dataframe with the same key columns and time columns to
  // generate aggregates within the Sawtooth of the time points
  // we expect queries to contain the partition column
  def temporalEvents(queriesUnfilteredDf: DataFrame,
                     queryTimeRange: Option[TimeRange] = None,
                     resolution: Resolution = FiveMinuteResolution): DataFrame = {

    val queriesDf = skewFilter
      .map { queriesUnfilteredDf.filter }
      .getOrElse(queriesUnfilteredDf.removeNulls(keyColumns))

    val TimeRange(minQueryTs, maxQueryTs) = queryTimeRange.getOrElse(queriesDf.calculateTimeRange)
    val hopsRdd = hopsAggregate(minQueryTs, resolution)

    def headStart(ts: Long): Long = TsUtils.round(ts, resolution.hopSizes.min)
    queriesDf.validateJoinKeys(inputDf, keyColumns)

    val queriesKeyGen = FastHashing.generateKeyBuilder(keyColumns.toArray, queriesDf.schema)
    val queryTsIndex = queriesDf.schema.fieldIndex(Constants.TimeColumn)
    val queryTsType = queriesDf.schema(queryTsIndex).dataType
    assert(queryTsType == LongType, s"ts column needs to be long type, but found $queryTsType")
    val partitionIndex = queriesDf.schema.fieldIndex(tableUtils.partitionColumn)

    // group the data to collect all the timestamps by key and headStart
    // key, headStart -> timestamps in [headStart, nextHeadStart)
    // nextHeadStart = headStart + minHopSize
    val queriesByHeadStarts = queriesDf.rdd
      .map { row =>
        val tsVal = row.get(queryTsIndex)
        assert(tsVal != null, "ts column cannot be null in left source or query df")
        val ts = tsVal.asInstanceOf[Long]
        val partition = row.get(partitionIndex).toString
        ((queriesKeyGen(row), headStart(ts)), TimeTuple.make(ts, partition))
      }
      .groupByKey()
      .mapValues { _.toArray.uniqSort(TimeTuple) }
    // uniqSort to produce one row per key
    // otherwise the mega-join will produce square number of rows.

    val sawtoothAggregator =
      new SawtoothAggregator(aggregations, selectedSchema, resolution)

    // create the IRs up to minHop accuracy
    val headStartsWithIrs = queriesByHeadStarts.keys
      .groupByKey()
      .leftOuterJoin(hopsRdd)
      .flatMap {
        case (keys, (headStarts, hopsOpt)) =>
          val headStartsArray = headStarts.toArray
          util.Arrays.sort(headStartsArray)
          val headStartIrs = sawtoothAggregator.computeWindows(hopsOpt.orNull, headStartsArray)
          headStartsArray.indices.map { i => (keys, headStartsArray(i)) -> headStartIrs(i) }
      }

    // this can be fused into hop generation
    val inputKeyGen = FastHashing.generateKeyBuilder(keyColumns.toArray, inputDf.schema)
    val minHeadStart = headStart(minQueryTs)
    val eventsByHeadStart = inputDf
      .filter(s"${Constants.TimeColumn} between $minHeadStart and $maxQueryTs")
      .rdd
      .groupBy { (row: Row) => inputKeyGen(row) -> headStart(row.getLong(tsIndex)) }

    // three-way join
    // queries by headStart, events by headStart, IR values as of headStart.
    val outputRdd = queriesByHeadStarts
      .leftOuterJoin(headStartsWithIrs)
      .leftOuterJoin(eventsByHeadStart)
      .flatMap {
        case ((keys: KeyWithHash, _: Long),
              ((queriesWithPartition: Array[TimeTuple.typ], headStartIrOpt: Option[Array[Any]]),
               eventsOpt: Option[Iterable[Row]])) =>
          val inputsIt: Iterator[RowWrapper] = {
            eventsOpt.map(_.map(SparkConversions.toChrononRow(_, tsIndex)).iterator).orNull
          }
          val queries = queriesWithPartition.map { TimeTuple.getTs }
          val irs = sawtoothAggregator.cumulate(inputsIt, queries, headStartIrOpt.orNull)
          queries.indices.map { i =>
            (keys.data ++ queriesWithPartition(i).toArray, normalizeOrFinalize(irs(i)))
          }
      }

    toDf(outputRdd, Seq(Constants.TimeColumn -> LongType, tableUtils.partitionColumn -> StringType))
  }

  def flattenOutputArrayType(
      hopsArrays: RDD[(KeyWithHash, HopsAggregator.OutputArrayType)]): RDD[(Array[Any], Array[Any])] = {
    hopsArrays.flatMap {
      case (keyWithHash: KeyWithHash, hopsArray: HopsAggregator.OutputArrayType) =>
        hopsArray.headOption match {
          case Some(dailyHops) =>
            dailyHops.map { hopIr =>
              val timestamp = hopIr.last.asInstanceOf[Long]
              val normalizedIR = flattenedAgg.normalize(hopIr.dropRight(1))
              val dedupedIR = uniqueIncrementalIndices.map(normalizedIR) // match incrementalSchema
              ((keyWithHash.data :+ tableUtils.partitionSpec.at(timestamp) :+ timestamp), dedupedIR)
            }
          case None => Iterator.empty
        }
    }
  }

  def convertHopsToDf(hops: RDD[(KeyWithHash, HopsAggregator.OutputArrayType)],
                      schema: Array[(String, ai.chronon.api.DataType)]): DataFrame = {
    val hopsDf = flattenOutputArrayType(hops)
    toDf(hopsDf,
         Seq(tableUtils.partitionColumn -> StringType, Constants.TimeColumn -> LongType),
         Some(SparkConversions.fromChrononSchema(schema)))
  }

  // convert raw data into IRs, collected by hopSizes
  // TODO cache this into a table: interface below
  // Class HopsCacher(keySchema, irSchema, resolution) extends RddCacher[(KeyWithHash, HopsOutput)]
  //  buildTableRow((keyWithHash, hopsOutput)) -> GenericRowWithSchema
  //  buildRddRow(GenericRowWithSchema) -> (keyWithHash, hopsOutput)
  def hopsAggregate(minQueryTs: Long, resolution: Resolution): RDD[(KeyWithHash, HopsAggregator.OutputArrayType)] = {
    val hopsAggregator =
      new HopsAggregator(minQueryTs, aggregations, selectedSchema, resolution)
    val keyBuilder: Row => KeyWithHash =
      FastHashing.generateKeyBuilder(keyColumns.toArray, inputDf.schema)

    tableUtils
      .preAggRepartition(inputDf.rdd)
      .keyBy(keyBuilder)
      .mapValues(SparkConversions.toChrononRow(_, tsIndex))
      .aggregateByKey(zeroValue = hopsAggregator.init())(
        seqOp = hopsAggregator.update,
        combOp = hopsAggregator.merge
      )
      .mapValues { hopsAggregator.toTimeSortedArray }
  }

  protected[spark] def toDf(aggregateRdd: RDD[(Array[Any], Array[Any])],
                            additionalFields: Seq[(String, DataType)],
                            schema: Option[StructType] = None): DataFrame = {
    val finalKeySchema = StructType(keySchema ++ additionalFields.map { case (name, typ) => StructField(name, typ) })
    KvRdd(aggregateRdd, finalKeySchema, schema.getOrElse(postAggSchema)).toFlatDf
  }

  private def normalizeOrFinalize(ir: Array[Any]): Array[Any] =
    if (finalize) {
      windowAggregator.finalize(ir)
    } else {
      windowAggregator.normalize(ir)
    }

  // Per-hole worker: aggregates `range` into daily IRs and writes them to the incremental table.
  def computeIncrementalDf(incrementalOutputTable: String,
                           range: PartitionRange,
                           tableProps: Map[String, String],
                           resolution: Resolution = DailyResolution) = {
    require(resolution == DailyResolution,
            s"Incremental IRs are daily; computeIncrementalDf requires DailyResolution, got $resolution")

    val hops = hopsAggregate(range.toTimePoints.min, resolution)
    val hopsDf: DataFrame = convertHopsToDf(hops, incrementalSchema)
    // hopsAggregate emits hops outside `range` (the source scan is window-widened); clamp the write
    // so dynamic partition overwrite cannot clobber neighbors with window-truncated data.
    val clampedDf = hopsDf.filter(hopsDf.col(tableUtils.partitionColumn).between(range.start, range.end))
    val incrementalTableProps = Option(tableProps).getOrElse(Map.empty) ++ Map(
      Constants.ChrononGenerated -> "true",
      Constants.ChrononTableType -> Constants.TableType.GroupByIncremental
    )
    clampedDf.save(incrementalOutputTable, incrementalTableProps)
  }
}

// TODO: truncate queryRange for caching
object GroupBy {
  @transient lazy val logger = LoggerFactory.getLogger(getClass)

  // Need to use a case class here to allow null matching
  case class SourceDataProfile(earliestRequired: String, earliestPresent: String, latestAllowed: String)

  // if the source is a join - we are going to materialize the underlying table
  // and replace the joinSource with Event or Entity Source
  def replaceJoinSource(groupByConf: api.GroupBy,
                        queryRange: PartitionRange,
                        tableUtils: TableUtils,
                        computeDependency: Boolean = true,
                        showDf: Boolean = false): api.GroupBy = {
    val result = groupByConf.deepCopy()
    val newSources: java.util.List[api.Source] = groupByConf.sources.toScala.map { source =>
      if (source.isSetJoinSource) {
        logger.info("Join source detected. Materializing the join.")
        val joinSource = source.getJoinSource
        val joinConf = joinSource.join
        // materialize the table with the right end date. QueryRange.end could be shifted for temporal events
        val beforeDs = tableUtils.partitionSpec.before(queryRange.end)
        val isPreShifted =
          groupByConf.dataModel == DataModel.Events && groupByConf.inferredAccuracy == Accuracy.TEMPORAL
        val endDate = if (isPreShifted) beforeDs else queryRange.end

        val join = new Join(joinConf, endDate, tableUtils, showDf = showDf)
        if (computeDependency) {
          val df = join.computeJoin()
          if (showDf) {
            logger.info(
              s"printing output data from groupby::join_source: ${groupByConf.metaData.name}::${joinConf.metaData.name}")
            df.prettyPrint()
          }
        }
        val joinOutputTable = joinConf.metaData.outputTable
        val topic = joinConf.left.topic
        val newSource = joinConf.left.deepCopy()
        if (newSource.isSetEvents) {
          val events = newSource.getEvents
          events.setQuery(joinSource.query)
          events.setTable(joinOutputTable)
          // set invalid topic to make sure inferAccuracy works as expected
          events.setTopic(topic + Constants.TopicInvalidSuffix)
        } else if (newSource.isSetEntities) {
          val entities = newSource.getEntities
          entities.setQuery(joinSource.query)
          entities.setSnapshotTable(joinOutputTable)
          // TODO: enrich the mutations too, so that a chained entity source can be backfilled point in time.
          // Today only the snapshot gets the parent join's columns. The mutations stay the raw rows of the
          // left's mutation table, and GroupBy.from fails with the reason when the query doesn't resolve on them.
          // The fix is to run the parent join's parts and derivations over the mutation rows, at their mutation
          // time, into a table of their own, and to point the mutation table of this source at it.
          // Do note that mutations can only be backfilled if the aggregations are all deletable.
          // Serving doesn't need it: streaming enriches each mutation as it arrives.
          entities.setMutationTopic(joinConf.left.topic + Constants.TopicInvalidSuffix)
        }
        newSource
      } else {
        source
      }
    }.toJava
    result.setSources(newSources)
  }

  def from(groupByConfOld: api.GroupBy,
           queryRange: PartitionRange,
           tableUtils: TableUtils,
           computeDependency: Boolean,
           bloomMapOpt: Option[util.Map[String, BloomFilter]] = None,
           skewFilter: Option[String] = None,
           finalize: Boolean = true,
           showDf: Boolean = false,
           incrementalMode: Boolean = false): GroupBy = {
    logger.info(s"\n----[Processing GroupBy: ${groupByConfOld.metaData.name}]----")
    val groupByConf = replaceJoinSource(groupByConfOld, queryRange, tableUtils, computeDependency, showDf)
    val sourceQueryWindow: Option[Window] =
      if (incrementalMode) Some(new Window(queryRange.daysBetween, TimeUnit.DAYS)) else groupByConf.maxWindow
    val backfillQueryRange: PartitionRange =
      if (incrementalMode) PartitionRange(queryRange.end, queryRange.end)(tableUtils) else queryRange
    val inputDf =
      buildSourceDataFrame(groupByConf, backfillQueryRange, sourceQueryWindow, tableUtils, schemaOnly = false)

    def doesNotNeedTime = !Option(groupByConf.getAggregations).exists(_.toScala.needsTimestamp)
    def hasValidTimeColumn = inputDf.schema.find(_.name == Constants.TimeColumn).exists(_.dataType == LongType)
    assert(
      doesNotNeedTime || hasValidTimeColumn,
      s"Time column, ts doesn't exists (or is not a LONG type) for groupBy ${groupByConf.metaData.name}, but you either have windowed aggregation(s) or time based aggregation(s) like: " +
        "first, last, firstK, lastK. \n" +
        "Please note that for the entities case, \"ts\" needs to be explicitly specified in the selects."
    )
    val logPrefix = s"gb:{${groupByConf.metaData.name}}:"
    val keyColumns = groupByConf.getKeyColumns.toScala
    val skewFilteredDf = skewFilter
      .map { sf =>
        logger.info(s"$logPrefix filtering using skew filter:\n    $sf")
        val filtered = inputDf.filter(sf)
        filtered
      }
      .getOrElse(inputDf)

    val processedInputDf = bloomMapOpt.map { skewFilteredDf.filterBloom }.getOrElse { skewFilteredDf }

    // at-least one of the keys should be present in the row.
    val nullFilterClause = groupByConf.keyColumns.toScala.map(key => s"($key IS NOT NULL)").mkString(" OR ")
    val nullFiltered = processedInputDf.filter(nullFilterClause)
    if (showDf) {
      logger.info(s"printing input date for groupBy: ${groupByConf.metaData.name}")
      nullFiltered.prettyPrint()
    }

    // Generate mutation Df if required, align the columns with inputDf so no additional schema is needed by aggregator.
    val mutationSources = groupByConf.sources.toScala.filter { source =>
      source.isSetEntities && source.getEntities.isSetMutationTable
    }
    val mutationsColumnOrder = inputDf.columns ++ Constants.MutationFields.map(_.name)

    // replaceJoinSource enriches only the snapshot of a chained entity source with the parent join's columns.
    // Its mutations stay the raw rows of the parent join's left, so a point-in-time backfill only works when
    // those raw rows already have every column that the GroupBy's query reads.
    // The name of the parent join of each such source. replaceJoinSource keeps the order of the sources.
    val chainedEntityJoins: Map[api.Source, String] = groupByConfOld.sources.toScala
      .zip(groupByConf.sources.toScala)
      .collect {
        case (oldSource, source) if oldSource.isSetJoinSource && source.isSetEntities =>
          source -> oldSource.getJoinSource.join.metaData.name
      }
      .toMap

    def chainedEntityError(parentJoin: String, reason: String, cause: Throwable = null): IllegalArgumentException =
      new IllegalArgumentException(
        s"GroupBy ${groupByConf.metaData.name} can't be backfilled point in time: $reason " +
          s"The source is a join source whose parent join, $parentJoin, has an entity left. Only the snapshot of " +
          "such a source is enriched with the parent join's columns: its mutations are read from the left's " +
          "mutation table as they are. So the left needs a mutation table, and that table needs every column " +
          "the join source's query reads.",
        cause
      )

    def mutationDfFn(): DataFrame = {
      // Each chained entity source needs its own mutations. Without this check, the mutations of the other
      // sources would be applied, and the changes of this source would be left out of the backfill.
      chainedEntityJoins.foreach {
        case (source, parentJoin) =>
          if (!source.getEntities.isSetMutationTable) {
            throw chainedEntityError(parentJoin, "one of its sources has no mutation table.")
          }
      }
      if (groupByConf.inferredAccuracy != api.Accuracy.TEMPORAL || mutationSources.isEmpty) {
        throw new IllegalArgumentException(
          s"GroupBy ${groupByConf.metaData.name} can't be backfilled point in time: a TEMPORAL GroupBy on " +
            "entities needs a mutation table on its sources, and none is set.")
      }
      val mutationDf = mutationSources
        .map { ms =>
          val partitionColumn = tableUtils.getPartitionColumn(ms.query)
          val query = renderDataSourceQuery(
            groupByConf,
            ms,
            groupByConf.getKeyColumns.toScala,
            queryRange.shift(1),
            tableUtils,
            groupByConf.maxWindow,
            groupByConf.inferredAccuracy,
            partitionColumn = partitionColumn,
            mutations = true
          )
          try {
            tableUtils.sqlWithDefaultPartitionColumn(query, partitionColumn)
          } catch {
            // only the query of a chained source gets the reason: any other failure keeps its own error
            case e: AnalysisException if chainedEntityJoins.contains(ms) =>
              throw chainedEntityError(
                chainedEntityJoins(ms),
                s"the query of one of its sources doesn't resolve on the mutation table (${e.getMessage}).",
                e)
          }
        }
        .reduce { (df1, df2) =>
          val columns1 = df1.schema.fields.map(_.name)
          df1.union(df2.selectExpr(columns1: _*))
        }
        .selectExpr(mutationsColumnOrder: _*)
      val df: DataFrame = bloomMapOpt.map { mutationDf.filterBloom }.getOrElse { mutationDf }

      if (showDf) {
        logger.info(s"printing mutation data for groupBy: ${groupByConf.metaData.name}")
        df.prettyPrint()
      }
      df
    }

    // incremental mode stores un-finalized IRs in the table, so never finalize here.
    val finalizeValue = if (incrementalMode) false else finalize

    new GroupBy(Option(groupByConf.getAggregations).map(_.toScala).orNull,
                keyColumns,
                nullFiltered,
                mutationDfFn,
                finalize = finalizeValue)
  }

  def getIntersectedRange(source: api.Source,
                          queryRange: PartitionRange,
                          tableUtils: TableUtils,
                          window: Option[api.Window]): PartitionRange = {
    val PartitionRange(queryStart, queryEnd) = queryRange
    val effectiveEnd = (Option(queryRange.end) ++ Option(source.query.endPartition))
      .reduceLeftOption(Ordering[String].min)
      .orNull
    val dataProfile: SourceDataProfile = source.dataModel match {
      case Entities => SourceDataProfile(queryStart, source.query.startPartition, effectiveEnd)
      case Events =>
        if (Option(source.getEvents.isCumulative).getOrElse(false)) {
          lazy val latestAvailable: Option[String] =
            tableUtils.lastAvailablePartition(source.table, source.subPartitionFilters)
          val latestValid: String = Option(source.query.endPartition).getOrElse(latestAvailable.orNull)
          SourceDataProfile(latestValid, latestValid, latestValid)
        } else {
          val minQuery = tableUtils.partitionSpec.before(queryStart)
          val windowStart: String = window.map(tableUtils.partitionSpec.minus(minQuery, _)).orNull
          lazy val firstAvailable = tableUtils.firstAvailablePartition(source.table, source.subPartitionFilters)
          val sourceStart = Option(source.query.startPartition).getOrElse(firstAvailable.orNull)
          SourceDataProfile(windowStart, sourceStart, effectiveEnd)
        }
    }

    val sourceRange = PartitionRange(dataProfile.earliestPresent, dataProfile.latestAllowed)(tableUtils)
    val queryableDataRange =
      PartitionRange(dataProfile.earliestRequired, Seq(queryEnd, dataProfile.latestAllowed).max)(tableUtils)
    val intersectedRange = sourceRange.intersect(queryableDataRange)
    logger.info(s"""
               |Computing intersected range as:
               |   query range: $queryRange
               |   query window: $window
               |   source table: ${source.table}
               |   source data range: $sourceRange
               |   source start/end: ${source.query.startPartition}/${source.query.endPartition}
               |   source data model: ${source.dataModel}
               |   queryable data range: $queryableDataRange
               |   intersected range: $intersectedRange
               |""".stripMargin)
    intersectedRange
  }

  def renderDataSourceQuery(groupByConf: api.GroupBy,
                            source: api.Source,
                            keys: Seq[String],
                            queryRange: PartitionRange,
                            tableUtils: TableUtils,
                            window: Option[api.Window],
                            accuracy: api.Accuracy,
                            partitionColumn: String,
                            mutations: Boolean = false): String = {

    val sourceTableIsPartitioned = tableUtils.isPartitioned(source.table, source.partitionColumnOpt)

    val intersectedRange: Option[PartitionRange] = if (sourceTableIsPartitioned) {
      Some(getIntersectedRange(source, queryRange, tableUtils, window))
    } else None

    var metaColumns: Map[String, String] = Map(partitionColumn -> null)
    if (mutations) {
      metaColumns ++= Map(
        Constants.ReversalColumn -> source.query.reversalColumn,
        Constants.MutationTimeColumn -> source.query.mutationTimeColumn
      )
    }
    val timeMapping = if (source.dataModel == Entities) {
      Option(source.query.timeColumn).map(Constants.TimeColumn -> _)
    } else {
      if (accuracy == api.Accuracy.TEMPORAL) {
        Some(Constants.TimeColumn -> source.query.timeColumn)
      } else {
        val dsBasedTimestamp = // 1 millisecond before ds + 1
          s"(((UNIX_TIMESTAMP($partitionColumn, '${tableUtils.partitionSpec.format}') + 86400) * 1000) - 1)"

        Some(Constants.TimeColumn -> Option(source.query.timeColumn).getOrElse(dsBasedTimestamp))
      }
    }
    logger.info(s"""
         |Time Mapping: $timeMapping
         |""".stripMargin)
    metaColumns ++= timeMapping

    val partitionConditions = intersectedRange.map(_.whereClauses(partitionColumn)).getOrElse(Seq.empty)

    logger.info(s"""
         |Rendering source query:
         |   intersected/effective scan range: $intersectedRange
         |   partitionConditions: $partitionConditions
         |   metaColumns: $metaColumns
         |""".stripMargin)

    if (mutations && !source.getEntities.isSetMutationTable) {
      throw new Exception(s"mutationTopic is not set for groupby ${groupByConf.metaData.name} with Accuracy.TEMPORAL")
    }
    // chronon run ds macro is only supported for group bys
    // Use intersectedRange for validation when available, since it represents the actual data being scanned.
    // This allows bootstrap phase to work with multi-day queryRange as long as the intersectedRange is single day.
    // When spark.chronon.group_by.use_query_range_for_run_ds is true and queryRange is a single day,
    // resolve ChrononRunDs from queryRange.start instead of intersectedRange.
    val useQueryRangeForRunDs = tableUtils.sparkSession.conf
      .get("spark.chronon.group_by.use_query_range_for_run_ds", "false")
      .toBoolean
    val selects = Option(source.query.selects)
      .map(_.toScala.map(keyValue => {
        if (keyValue._2.contains(Constants.ChrononRunDs)) {
          val parametricMacro = if (useQueryRangeForRunDs) {
            assert(
              queryRange.isSingleDay,
              s"ChrononRunDs with use_query_range_for_run_ds is only supported for single day queries. " +
                s"queryRange: ${queryRange.start} to ${queryRange.end}"
            )
            ParametricMacro(Constants.ChrononRunDs, _ => s"'${queryRange.start}'")
          } else {
            assert(
              intersectedRange.isDefined && intersectedRange.get.isSingleDay,
              s"ChrononRunDs is only supported for single day queries. " +
                s"intersectedRange: ${intersectedRange.map(r => s"${r.start} to ${r.end}").getOrElse("undefined")}, " +
                s"queryRange: ${queryRange.start} to ${queryRange.end}"
            )
            ParametricMacro(Constants.ChrononRunDs, _ => intersectedRange.get.start)
          }
          (keyValue._1, parametricMacro.replace(keyValue._2))
        } else {
          keyValue
        }
      }))
      .orNull
    val query = api.QueryUtils.build(
      selects,
      if (mutations) source.getEntities.mutationTable.cleanSpec else source.table,
      Option(source.query.wheres).map(_.toScala).getOrElse(Seq.empty[String]) ++ partitionConditions,
      metaColumns ++ keys.map(_ -> null)
    )
    query
  }

  /**
    * Unions all of the GroupBy's sources into one schema-aligned input DataFrame.
    *
    * @param window query window (None uses the config's maxWindow)
    * @param schemaOnly if true, returns an empty (limit 0) DataFrame with just the schema
    */
  private def buildSourceDataFrame(
      groupByConf: api.GroupBy,
      range: PartitionRange,
      window: Option[Window],
      tableUtils: TableUtils,
      schemaOnly: Boolean = false
  ): DataFrame = {
    groupByConf.sources.toScala
      .map { source =>
        val partitionColumn = tableUtils.getPartitionColumn(source.query)
        val df = tableUtils.sqlWithDefaultPartitionColumn(
          renderDataSourceQuery(
            groupByConf,
            source,
            groupByConf.getKeyColumns.toScala,
            range,
            tableUtils,
            window.orElse(groupByConf.maxWindow),
            groupByConf.inferredAccuracy,
            partitionColumn = partitionColumn
          ),
          existingPartitionColumn = partitionColumn
        )
        if (schemaOnly) df.limit(0) else df
      }
      .reduce { (df1, df2) =>
        // align the columns by name - when one source has select * the ordering might not be aligned
        val columns1 = df1.schema.fields.map(_.name)
        df1.union(df2.selectExpr(columns1: _*))
      }
  }

  /**
    * Producer: idempotently fills the per-day IR table (`<table>_daily_inc`) for `[range.start -
    * maxWindow, range.end]` (no-op when already complete, via unfilledRanges). Returns the queryable
    * range a reader must scan and the unwindowed aggregation parts. Distinct from the instance-level
    * `computeIncrementalDf`, which is the per-hole worker that writes a single sub-range.
    *
    * @param stepDays chunk size for filling holes. Supplied by the CLI --step-days (default 30, see
    *                 OfflineSubcommand in Driver.scala); None (caller omits it) fills in one write.
    */
  def computeIncrementalDf(
      groupByConf: api.GroupBy,
      range: PartitionRange,
      tableUtils: TableUtils,
      incrementalOutputTable: String,
      stepDays: Option[Int] = None
  ): (PartitionRange, Seq[api.AggregationPart]) = {

    val tableProps: Map[String, String] = Option(groupByConf.metaData.tableProperties)
      .map(_.toScala)
      .orNull

    val maxWindow = groupByConf.maxWindow.getOrElse(
      throw new IllegalArgumentException(
        s"GroupBy ${groupByConf.metaData.name} has no windowed aggregations. " +
          "Incremental mode requires at least one windowed aggregation."))

    val incrementalQueryableRange = PartitionRange(
      tableUtils.partitionSpec.minus(range.start, maxWindow),
      range.end
    )(tableUtils)

    logger.info(
      s"Materializing incremental df to $incrementalOutputTable for queryable range $incrementalQueryableRange")

    // Source-aware hole detection: a day only counts as a hole if the source has data for it, so
    // days before the source's first partition are not treated as (unfillable) holes. Cumulative
    // sources carry all history in the latest partition, so they opt out of input intersection.
    val inputTables = groupByConf.getSources.toScala.map(_.table)
    val inputPartitionColumns = groupByConf.getSources.toScala
      .map(s => s.table -> Option(s.query.partitionColumn))
      .collect { case (tbName, Some(partitionCol)) => tbName -> partitionCol }
      .toMap
    val isAnySourceCumulative =
      groupByConf.getSources.toScala.exists(s => s.isSetEvents() && s.getEvents().isCumulative)
    val partitionRangeHoles: Option[Seq[PartitionRange]] =
      tableUtils.unfilledRanges(
        incrementalOutputTable,
        incrementalQueryableRange,
        inputTables = if (isAnySourceCumulative) None else Some(inputTables),
        inputTableToPartitionColumnsMap = inputPartitionColumns,
        skipFirstHole = false
      )

    val aggregationParts = groupByConf.getAggregations.toScala.flatMap(_.unWindowed)

    partitionRangeHoles.foreach { holes =>
      holes.foreach { hole =>
        val subRanges = stepDays.map(hole.steps).getOrElse(Seq(hole))
        subRanges.foreach { subRange =>
          logger.info(s"Filling hole in incremental table: $subRange")
          val incrementalGroupByBackfill =
            from(groupByConf, subRange, tableUtils, computeDependency = true, incrementalMode = true)
          incrementalGroupByBackfill.computeIncrementalDf(incrementalOutputTable, subRange, tableProps)
        }
      }
    }

    (incrementalQueryableRange, aggregationParts)
  }

  // Recursively convert Spark types to the Java types that RowAggregator.denormalize() expects
  // (e.g. FIRST_K's Array<Struct> -> ArrayList[Array]). Object-level (not a per-row closure) so it
  // is not re-allocated for every row.
  private def convertSparkToJava(value: Any): Any =
    value match {
      case null => null
      case r: Row =>
        r.toSeq.map(convertSparkToJava).toArray
      case arr: scala.collection.mutable.WrappedArray[_] =>
        new java.util.ArrayList[Any](arr.map(convertSparkToJava).toSeq.asJava)
      case map: scala.collection.Map[_, _] =>
        val javaMap = new java.util.HashMap[Any, Any]()
        map.foreach { case (k, v) => javaMap.put(k, convertSparkToJava(v)) }
        javaMap
      case other => other
    }

  private def convertIncrementalDfToHops(
      incrementalDf: DataFrame,
      aggregationParts: Seq[api.AggregationPart],
      groupByConf: api.GroupBy,
      tableUtils: TableUtils,
      inputSchema: Seq[(String, api.DataType)]): RDD[(KeyWithHash, HopsAggregator.OutputArrayType)] = {

    val keyColumns = groupByConf.getKeyColumns.toScala
    val keyBuilder: Row => KeyWithHash =
      FastHashing.generateKeyBuilder(keyColumns.toArray, incrementalDf.schema)

    // Resolve column indices once on the driver (capture the schema, not the DataFrame).
    val partitionSpec = tableUtils.partitionSpec
    val partitionColIndex = incrementalDf.schema.fieldIndex(tableUtils.partitionColumn)
    val irColIndices: Array[Int] =
      aggregationParts.map(part => incrementalDf.schema.fieldIndex(part.incrementalOutputColumnName)).toArray
    val numParts = aggregationParts.length

    incrementalDf.rdd
      .mapPartitions { rows =>
        // Reconstruct RowAggregator per partition (avoids serializing TimedDispatcher).
        val rowAggregator = new RowAggregator(inputSchema, aggregationParts)

        rows.map { row =>
          val ts = partitionSpec.epochMillis(row.getString(partitionColIndex))

          val normalizedIrs = new Array[Any](numParts)
          var idx = 0
          while (idx < numParts) {
            normalizedIrs(idx) = convertSparkToJava(row.get(irColIndices(idx)))
            idx += 1
          }
          val irs = rowAggregator.denormalize(normalizedIrs)

          // HopIR is [IR1, ..., IRn, ts]
          val hopIr: HopIr = irs :+ ts
          (keyBuilder(row), hopIr)
        }
      }
      // aggregateByKey (map-side combine) over groupByKey for skew resilience: a hot key's hops are
      // merged incrementally instead of shuffled to one task as a single Iterable.
      .aggregateByKey(mutable.ArrayBuffer.empty[HopIr])(
        seqOp = (buf, hop) => buf += hop,
        combOp = (a, b) => a ++= b
      )
      .mapValues { hopIrs =>
        val sortedHops = hopIrs.toArray.sortBy(_.last.asInstanceOf[Long])
        Array(sortedHops)
      }
  }

  /**
    * Consumer: builds a GroupBy backed by the per-day IR table, overriding hopsAggregate to return
    * the cached hops instead of scanning raw events. Mode-agnostic adapter (backfill/upload/join all
    * route through hopsAggregate) - keep it free of consumer-specific logic.
    *
    * @param buildIfMissing true = ensure-then-read (ad hoc); false = read-only (production, behind a
    *        producer node that is the sole writer).
    */
  def fromIncrementalDf(
      groupByConf: api.GroupBy,
      range: PartitionRange,
      tableUtils: TableUtils,
      stepDays: Option[Int] = None,
      buildIfMissing: Boolean = true
  ): GroupBy = {

    val incrementalOutputTable = groupByConf.metaData.incrementalOutputTable
    assert(incrementalOutputTable != null,
           s"incrementalOutputTable is not set for GroupBy: ${groupByConf.metaData.name}")

    val (incrementalQueryableRange, aggregationParts) =
      if (buildIfMissing) {
        // ensure-then-read: fill any holes (no-op if already complete), then read.
        computeIncrementalDf(groupByConf, range, tableUtils, incrementalOutputTable, stepDays)
      } else {
        // read-only: derive the queryable range / parts without writing (assumes an upstream
        // producer node already materialized the table).
        val maxWindow = groupByConf.maxWindow.getOrElse(
          throw new IllegalArgumentException(
            s"GroupBy ${groupByConf.metaData.name} has no windowed aggregations. " +
              "Incremental mode requires at least one windowed aggregation."))
        val queryableRange = PartitionRange(
          tableUtils.partitionSpec.minus(range.start, maxWindow),
          range.end
        )(tableUtils)
        (queryableRange, groupByConf.getAggregations.toScala.flatMap(_.unWindowed))
      }

    val (_, incrementalDf: DataFrame) = incrementalQueryableRange.scanQueryStringAndDf(null, incrementalOutputTable)

    // Empty DF carrying the raw source schema - the GroupBy needs inputDf's schema to match the
    // aggregation input columns; it is never read (hopsAggregate is overridden below).
    val sourceDf = buildSourceDataFrame(groupByConf, range, None, tableUtils, schemaOnly = true)

    // Pass the lightweight schema (not a RowAggregator) so executors rebuild it without serializing
    // the TimedDispatcher.
    val chrononSchema = SparkConversions.toChrononSchema(sourceDf.schema)

    val incrementalHops =
      convertIncrementalDfToHops(incrementalDf, aggregationParts, groupByConf, tableUtils, chrononSchema)

    new GroupBy(
      groupByConf.getAggregations.toScala,
      groupByConf.getKeyColumns.toScala,
      sourceDf,
      () => null
    ) {
      // Serve the precomputed daily IRs instead of aggregating raw events. Reject non-daily
      // resolutions (e.g. a TEMPORAL consumer passing FiveMinuteResolution) rather than mis-serving.
      override def hopsAggregate(minQueryTs: Long,
                                 resolution: Resolution): RDD[(KeyWithHash, HopsAggregator.OutputArrayType)] = {
        require(resolution == DailyResolution,
                s"Incremental hops are daily; hopsAggregate requires DailyResolution, got $resolution")
        incrementalHops
      }
    }
  }

  def computeBackfill(groupByConf: api.GroupBy,
                      endPartition: String,
                      tableUtils: TableUtils,
                      stepDays: Option[Int] = None,
                      overrideStartPartition: Option[String] = None,
                      skipFirstHole: Boolean = true,
                      incrementalMode: Boolean = false): Unit = {
    assert(
      groupByConf.backfillStartDate != null,
      s"GroupBy:${groupByConf.metaData.name} has null backfillStartDate. This needs to be set for offline backfilling.")
    // Incremental mode currently only supports SNAPSHOT accuracy with event sources.
    // (Temporal accuracy and entity sources may be supported later.)
    require(
      !incrementalMode ||
        (groupByConf.inferredAccuracy == Accuracy.SNAPSHOT && groupByConf.dataModel == Events),
      s"GroupBy:${groupByConf.metaData.name} has incremental mode enabled, which is only supported for " +
        s"SNAPSHOT accuracy with event sources (found accuracy=${groupByConf.inferredAccuracy}, " +
        s"dataModel=${groupByConf.dataModel})."
    )
    groupByConf.setups.foreach(tableUtils.sql)
    val historicalBackfill = !groupByConf.metaData.isSetHistoricalBackfill || groupByConf.metaData.historicalBackfill
    val effectiveOverrideStartPartition = if (historicalBackfill) {
      overrideStartPartition
    } else {
      logger.info(
        s"Historical backfill is set to false for GroupBy ${groupByConf.metaData.name}. " +
          s"Backfilling latest single partition only: $endPartition")
      Some(endPartition)
    }
    val overrideStart = effectiveOverrideStartPartition.getOrElse(groupByConf.backfillStartDate)
    val outputTable = groupByConf.metaData.outputTable
    val tableProps = Option(groupByConf.metaData.tableProperties)
      .map(_.toScala.toMap)
      .getOrElse(Map.empty) ++ Map(
      Constants.ChrononGenerated -> "true",
      Constants.ChrononTableType -> Constants.TableType.GroupBy
    )
    val inputTables = groupByConf.getSources.toScala.map(_.table)
    val inputPartitionColumns = groupByConf.getSources.toScala
      .map(s => s.table -> Option(s.query.partitionColumn))
      .collect {
        case (tbName, Some(partitionCol)) => tbName -> partitionCol
      }
      .toMap

    val isAnySourceCumulative =
      groupByConf.getSources.toScala.exists(s => s.isSetEvents() && s.getEvents().isCumulative)
    val groupByUnfilledRangesOpt =
      tableUtils.unfilledRanges(
        outputTable,
        PartitionRange(overrideStart, endPartition)(tableUtils),
        if (isAnySourceCumulative) None else Some(inputTables),
        inputTableToPartitionColumnsMap = inputPartitionColumns,
        skipFirstHole = skipFirstHole
      )

    if (groupByUnfilledRangesOpt.isEmpty) {
      logger.info(s"""Nothing to backfill for $outputTable - given
           |endPartition of $endPartition
           |backfill start of $overrideStart
           |Exiting...""".stripMargin)
      return
    }
    val groupByUnfilledRanges = groupByUnfilledRangesOpt.get
    logger.info(s"group by unfilled ranges: $groupByUnfilledRanges")
    val exceptions = mutable.Buffer.empty[String]
    groupByUnfilledRanges.foreach {
      case groupByUnfilledRange =>
        try {
          val stepRanges = stepDays.map(groupByUnfilledRange.steps).getOrElse(Seq(groupByUnfilledRange))
          logger.info(s"Group By ranges to compute: ${stepRanges.map {
            _.toString
          }.pretty}")
          stepRanges.zipWithIndex.foreach {
            case (range, index) =>
              logger.info(s"Computing group by for range: $range [${index + 1}/${stepRanges.size}]")
              val groupByBackfill: GroupBy = if (incrementalMode) {
                fromIncrementalDf(groupByConf, range, tableUtils, stepDays)
              } else {
                from(groupByConf, range, tableUtils, computeDependency = true)
              }
              val outputDf = groupByConf.dataModel match {
                // group by backfills have to be snapshot only
                case Entities => groupByBackfill.snapshotEntities
                case Events   => groupByBackfill.snapshotEvents(range)
              }
              if (!groupByConf.hasDerivations) {
                outputDf.save(outputTable, tableProps)
              } else {
                val finalOutputColumns = groupByConf.derivationsScala
                  .finalOutputColumn(
                    outputDf.columns,
                    ensureKeys = groupByConf.keys(tableUtils.partitionColumn)
                  )
                  .toSeq
                val result = outputDf.select(finalOutputColumns: _*)
                result.save(outputTable, tableProps)
              }
              logger.info(s"Wrote to table $outputTable, into partitions: $range")
          }
          logger.info(s"Wrote to table $outputTable for range: $groupByUnfilledRange")

        } catch {
          case err: Throwable =>
            exceptions += s"Error handling range ${groupByUnfilledRange} : ${err.getMessage}\n${err.traceString}"
        }
    }
    if (exceptions.nonEmpty) {
      val length = exceptions.length
      val fullMessage = exceptions.zipWithIndex
        .map {
          case (message, index) => s"[${index + 1}/${length} exceptions]\n${message}"
        }
        .mkString("\n")
      throw new Exception(fullMessage)
    }
  }

  /**
    * Factory method to create a GroupBy from Java ArrayLists.
    * This is useful for PySpark integration where Py4J works better with Java collections.
    *
    * @param aggregations Java ArrayList of aggregations
    * @param keyColumns Java ArrayList of key column names
    * @param inputDataFrame input DataFrame
    * @param mutationDataFrame mutation DataFrame (optional)
    * @param filterForSkew optional filter for skew
    * @param shouldFinalize whether to finalize the aggregations
    * @return GroupBy
    */
  def usingArrayList(aggregations: java.util.ArrayList[api.Aggregation],
                     keyColumns: java.util.ArrayList[String],
                     inputDataFrame: DataFrame,
                     mutationDataFrame: DataFrame = null,
                     filterForSkew: Option[String] = None,
                     shouldFinalize: Boolean = true): GroupBy = {
    val mutationFn: () => DataFrame = if (mutationDataFrame == null) null else () => mutationDataFrame
    new GroupBy(aggregations.toScala, keyColumns.toScala, inputDataFrame, mutationFn, filterForSkew, shouldFinalize)
  }
}
