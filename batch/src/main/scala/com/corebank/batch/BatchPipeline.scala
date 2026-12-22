package com.corebank.batch

import java.sql.{Connection, Timestamp}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.util.TimeZone
import com.corebank.common.{BronzeTables, PiiCipher, PiiHash, SilverRow, SilverTable}
import org.apache.spark.sql.{Encoder, Encoders, SparkSession}
import org.apache.spark.sql.functions.col

/**
 * Oracle -> bronze -> silver -> master data -> gold.
 *
 *   incremental  rows changed since the last successful run (default)
 *   full         every row; also marks silver rows that no longer exist in Oracle as deleted
 *   maintain     merges small bronze files and expires old table versions; run it daily
 *   query "SQL"  prints the result of a query; bronze is lake.bronze.batch_raw and lake.bronze.cdc_raw
 */
object BatchPipeline {
  private val ReadPartitions = 4

  def main(args: Array[String]): Unit = {
    PiiCipher.fromEnv(); PiiHash.fromEnv() // stop before reading anything if a key is missing
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
    val spark = SparkSession.builder().appName("corebank-batch")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SHUFFLE_PARTITIONS", "4"))
      .getOrCreate()
    def bronze = new Bronze(spark, BronzeTables.Config.fromEnv())
    def pipeline = new BatchPipeline(spark, Db.oracle, Db.mysql, bronze)
    try args.toList match {
      case Nil | List("incremental") => pipeline.run(full = false)
      case List("full")              => pipeline.run(full = true)
      case List("maintain")          => bronze.maintain(sys.env.getOrElse("BRONZE_KEEP_VERSIONS_DAYS", "7").toInt)
      case List("query", sql)        => bronze; spark.sql(sql).collect().foreach(r => println(r.mkString("\t")))
      case other => sys.error(s"Unknown arguments '${other.mkString(" ")}'. Use incremental, full, maintain or query \"SQL\".")
    } finally spark.stop()
  }
}

class BatchPipeline(spark: SparkSession, oracle: DbConfig, mysql: DbConfig, bronze: Bronze) {
  import BatchPipeline.ReadPartitions

  def run(full: Boolean): Unit = Db.using(mysql) { lock =>
    // Two batches at once would fight over the staging tables. MySQL frees the lock if this process dies.
    require(Db.queryOne(lock, "SELECT GET_LOCK('corebank_batch', 0)").contains("1"), "Another batch is already running")
    val startedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS)
    val batchId = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmssSSS").withZone(ZoneOffset.UTC).format(startedAt)
    val scn = Db.using(oracle)(Db.queryOne(_, "SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER FROM dual")).get.toLong
    val batch = BatchRun(batchId, Timestamp.from(startedAt), scn)
    execute("INSERT INTO ops.batch_runs (batch_id, mode, snapshot_scn, status) VALUES (?, ?, ?, 'RUNNING')",
      batchId, if (full) "full" else "incremental", scn)
    try {
      val rows = SourceTable.all.map { t =>
        val n = toBronze(t, batch, if (full) None else changedSince(t))
        toSilver(t, batch)
        if (full) markDeleted(t, batch)
        println(s"[batch $batchId] ${t.name}: $n rows")
        n
      }.sum
      buildMasterAndGold(batch.startedAt)
      // Last, so that a failed run is simply read again next time.
      SourceTable.all.foreach(advanceWatermark(_, batch))
      execute("UPDATE ops.batch_runs SET status = 'SUCCESS', rows_read = ?, finished_at = NOW(3) WHERE batch_id = ?", rows, batchId)
      println(s"[batch $batchId] SUCCESS, $rows rows at SCN $scn")
    } catch {
      case e: Throwable =>
        execute("UPDATE ops.batch_runs SET status = 'FAILED', error = ?, finished_at = NOW(3) WHERE batch_id = ?",
          String.valueOf(e.getMessage).take(1000), batchId)
        throw e
    }
  }

  private def execute(sql: String, args: Any*): Int = Db.using(mysql)(c => Db.execute(c, sql, args: _*))

  /**
   * Starts one hour before the watermark: a long transaction can commit after the previous run with an older
   * updated_at. Reading a row twice is harmless because silver writes are idempotent.
   */
  private def changedSince(t: SourceTable): Option[String] = Db.using(mysql) { c =>
    val overlap = sys.env.getOrElse("OVERLAP_MINUTES", "60").toInt
    Db.queryOne(c, s"SELECT DATE_FORMAT(watermark_ts - INTERVAL $overlap MINUTE, '%Y-%m-%d %H:%i:%s.%f') " +
      "FROM ops.watermarks WHERE source_table = ?", t.name).map(_.dropRight(3))
  }

  private def toBronze(t: SourceTable, batch: BatchRun, since: Option[String]): Long = {
    val src = Protection.encryptPii(spark.read.jdbc(oracle.url, t.query(batch.scn, since), split(t.pk), oracle.props))
    bronze.append(batch, t.name, t.pk, src)
    bronze.rows(batch, t.name).count()
  }

  private def split(pk: String): Array[String] =
    (0 until ReadPartitions).map(i => s"MOD($pk, $ReadPartitions) = $i").toArray

  private def toSilver(t: SourceTable, batch: BatchRun): Unit = {
    val (db, table, scn) = (mysql, t.silver, batch.scn) // locals, so the closures below do not capture this class
    implicit val enc: Encoder[SilverRow] = Encoders.javaSerialization(classOf[SilverRow])
    bronze.rows(batch, t.name).select("payload").as(Encoders.STRING)
      .map(p => table.toSilver(p, scn, false, "batch"))
      .foreachPartition { (rows: Iterator[SilverRow]) =>
        rows.grouped(5000).foreach { chunk =>
          val (good, bad) = chunk.partition(_.valid)
          Db.writeBatches(db, table.upsertSql, good.iterator)(SilverTable.bindUpsert(_, _))
          Db.writeBatches(db, SilverTable.REJECT_SQL, bad.iterator)(SilverTable.bindReject(_, _))
        }
      }
  }

  /**
   * Only rows older than this snapshot can be judged: anything newer came from the stream after it was taken.
   * The stream can also write between the read and the update, so the update checks again.
   */
  private def markDeleted(t: SourceTable, batch: BatchRun): Unit = {
    val (db, scn, pk) = (mysql, batch.scn, t.silver.pkColumn)
    val current = s"is_deleted = 0 AND source_scn < $scn"
    val update = s"UPDATE ${t.silver.target} SET is_deleted = 1, source_scn = $scn, loaded_by = 'batch' WHERE $pk = ? AND $current"
    spark.read.jdbc(db.url, s"(SELECT $pk FROM ${t.silver.target} WHERE $current) s", split(pk), db.props)
      .join(bronze.rows(batch, t.name).select("source_pk"), col(pk) === col("source_pk"), "left_anti")
      .as(Encoders.scalaLong)
      .foreachPartition { (keys: Iterator[Long]) => Db.writeBatches(db, update, keys)(_.setLong(1, _)) }
  }

  private def buildMasterAndGold(asOf: Timestamp): Unit = {
    def silver(name: String) = Db.read(spark, mysql, s"silver.$name")
    val mdm = CustomerMaster.build(silver("customers"))
    Db.publish(mysql, Seq(
      mdm.golden -> "mdm.customer_golden", mdm.xref -> "mdm.customer_xref", mdm.review -> "mdm.steward_review"))
    val (golden, xref) = (Db.read(spark, mysql, "mdm.customer_golden"), Db.read(spark, mysql, "mdm.customer_xref"))
    Db.publish(mysql, Seq(
      GoldMarts.customer360(golden, xref, silver("accounts"), silver("transactions"), asOf) -> "gold.customer_360",
      GoldMarts.dailyBranchSummary(silver("branches"), silver("accounts"), silver("transactions")) -> "gold.daily_branch_summary"))
  }

  private def advanceWatermark(t: SourceTable, batch: BatchRun): Unit =
    bronze.maxUpdatedAt(batch, t.name).foreach { ts =>
      execute("INSERT INTO ops.watermarks (source_table, watermark_ts) VALUES (?, ?) AS n " +
        "ON DUPLICATE KEY UPDATE watermark_ts = GREATEST(ops.watermarks.watermark_ts, n.watermark_ts)", t.name, ts)
    }
}
