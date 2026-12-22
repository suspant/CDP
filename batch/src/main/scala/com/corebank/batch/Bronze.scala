package com.corebank.batch

import java.sql.Timestamp
import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.jdk.CollectionConverters._
import com.corebank.common.BronzeTables
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.jdbc.JdbcCatalog
import org.apache.iceberg.spark.{Spark3Util, SparkCatalog}
import org.apache.iceberg.spark.actions.SparkActions
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** One batch run. Its rows are found again by batchId; startedAt is their partition, so nothing else is read. */
final case class BatchRun(batchId: String, startedAt: Timestamp, scn: Long)

/** Reads and writes the Iceberg bronze layer. */
class Bronze(spark: SparkSession, config: BronzeTables.Config) {
  private val Raw = "lake.bronze.batch_raw"

  spark.conf.set("spark.sql.catalog.lake", classOf[SparkCatalog].getName)
  spark.conf.set("spark.sql.catalog.lake.catalog-impl", classOf[JdbcCatalog].getName)
  config.properties.asScala.foreach { case (k, v) => spark.conf.set(s"spark.sql.catalog.lake.$k", v) }

  BronzeTables.createIfMissing(BronzeTables.catalog(config, spark.sparkContext.hadoopConfiguration))

  /** Appends the rows as JSON in one atomic commit, so retried Spark tasks cannot leave duplicates. */
  def append(run: BatchRun, table: String, pk: String, src: DataFrame): Unit =
    src.select(
      lit(run.batchId).as("batch_id"), lit(table).as("source_table"), col(pk).cast("long").as("source_pk"),
      lit(run.scn).as("source_scn"),
      to_json(struct(src.columns.toIndexedSeq.map(c => col(c).cast("string").as(c)): _*)).as("payload"),
      lit(run.startedAt).as("ingested_at"))
      .writeTo(Raw).option("check-nullability", "false").append()

  def rows(run: BatchRun, table: String): DataFrame =
    spark.table(Raw).where(
      col("ingested_at") === lit(run.startedAt) && col("batch_id") === run.batchId && col("source_table") === table)

  /** UPDATED_AT is written as yyyy-MM-dd HH:mm:ss.SSS, so text order is time order. */
  def maxUpdatedAt(run: BatchRun, table: String): Option[String] =
    Option(rows(run, table).agg(max(get_json_object(col("payload"), "$.UPDATED_AT"))).head().getString(0))

  /**
   * Merges the small files the stream commits at every checkpoint, then forgets old table versions.
   * No row is removed. Safe while both jobs are running.
   */
  def maintain(keepDays: Int): Unit =
    Seq(BronzeTables.BATCH_RAW, BronzeTables.CDC_RAW).foreach { id: TableIdentifier =>
      val table = Spark3Util.loadIcebergTable(spark, s"lake.$id")
      val actions = SparkActions.get(spark)
      val merged = actions.rewriteDataFiles(table).execute()
      actions.rewriteManifests(table).execute()
      actions.expireSnapshots(table)
        .expireOlderThan(Instant.now().minus(keepDays.toLong, ChronoUnit.DAYS).toEpochMilli).execute()
      println(s"[maintain] $id: ${merged.rewrittenDataFilesCount} files merged into ${merged.addedDataFilesCount}")
    }
}
