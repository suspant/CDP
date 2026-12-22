package com.corebank.batch

import java.sql.{Connection, Timestamp}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.TimeZone
import com.corebank.common.{PiiCipher, PiiHash, SilverRow, SilverTable}
import org.apache.spark.sql.{Encoder, Encoders, SaveMode, SparkSession}
import org.apache.spark.sql.functions._

/**
 * Oracle -> bronze -> silver -> master data -> gold.
 *
 *   incremental  rows changed since the last successful run (default)
 *   full         every row; also marks silver rows that no longer exist in Oracle as deleted
 */
object BatchPipeline {
  private val ReadPartitions = 4

  def main(args: Array[String]): Unit = {
    val full = args.headOption.getOrElse("incremental") match {
      case "full"        => true
      case "incremental" => false
      case other         => sys.error(s"Unknown mode '$other'. Use incremental or full.")
    }
    PiiCipher.fromEnv(); PiiHash.fromEnv() // stop before reading anything if a key is missing
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
    val spark = SparkSession.builder().appName("corebank-batch")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SHUFFLE_PARTITIONS", "4"))
      .getOrCreate()
    try new BatchPipeline(spark, Db.oracle, Db.mysql).run(full)
    finally spark.stop()
  }
}

class BatchPipeline(spark: SparkSession, oracle: DbConfig, mysql: DbConfig) {
  import BatchPipeline.ReadPartitions

  def run(full: Boolean): Unit = Db.using(mysql) { lock =>
    // Two batches at once would fight over the staging tables. MySQL frees the lock if this process dies.
    require(Db.queryOne(lock, "SELECT GET_LOCK('corebank_batch', 0)").contains("1"), "Another batch is already running")
    val startedAt = Instant.now()
    val batchId = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmssSSS").withZone(ZoneOffset.UTC).format(startedAt)
    val scn = Db.using(oracle)(Db.queryOne(_, "SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER FROM dual")).get.toLong
    execute("INSERT INTO ops.batch_runs (batch_id, mode, snapshot_scn, status) VALUES (?, ?, ?, 'RUNNING')",
      batchId, if (full) "full" else "incremental", scn)
    try {
      val rows = SourceTable.all.map { t =>
        val n = toBronze(t, batchId, scn, if (full) None else changedSince(t))
        toSilver(t, batchId, scn)
        if (full) markDeleted(t, batchId, scn)
        println(s"[batch $batchId] ${t.name}: $n rows")
        n
      }.sum
      buildMasterAndGold(Timestamp.from(startedAt))
      // Last, so that a failed run is simply read again next time.
      SourceTable.all.foreach(advanceWatermark(_, batchId))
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

  private def toBronze(t: SourceTable, batchId: String, scn: Long, since: Option[String]): Long = {
    val split = (0 until ReadPartitions).map(i => s"MOD(${t.pk}, $ReadPartitions) = $i").toArray
    val src = Protection.encryptPii(spark.read.jdbc(oracle.url, t.query(scn, since), split, oracle.props))
    src.select(
      lit(batchId).as("batch_id"), lit(t.name).as("source_table"), col(t.pk).cast("long").as("source_pk"),
      lit(scn).as("source_scn"),
      to_json(struct(src.columns.toIndexedSeq.map(c => col(c).cast("string").as(c)): _*)).as("payload"))
      .write.mode(SaveMode.Append).jdbc(mysql.url, "bronze.batch_raw", mysql.props)
    Db.using(mysql)(Db.queryOne(_, "SELECT COUNT(*) FROM bronze.batch_raw WHERE batch_id = ? AND source_table = ?",
      batchId, t.name)).get.toLong
  }

  private def toSilver(t: SourceTable, batchId: String, scn: Long): Unit = {
    val (db, table) = (mysql, t.silver) // locals, so the closures below do not capture this class
    implicit val enc: Encoder[SilverRow] = Encoders.javaSerialization(classOf[SilverRow])
    val split = (0 until ReadPartitions)
      .map(i => s"batch_id = '$batchId' AND source_table = '${t.name}' AND MOD(source_pk, $ReadPartitions) = $i").toArray
    spark.read.jdbc(db.url, "bronze.batch_raw", split, db.props)
      .select("payload").as(Encoders.STRING)
      .map(p => table.toSilver(p, scn, false, "batch"))
      .foreachPartition { (rows: Iterator[SilverRow]) =>
        rows.grouped(5000).foreach { chunk =>
          val (good, bad) = chunk.partition(_.valid)
          Db.writeBatches(db, table.upsertSql, good.iterator)(SilverTable.bindUpsert(_, _))
          Db.writeBatches(db, SilverTable.REJECT_SQL, bad.iterator)(SilverTable.bindReject(_, _))
        }
      }
  }

  /** Only rows older than this snapshot can be judged: anything newer came from the stream after it was taken. */
  private def markDeleted(t: SourceTable, batchId: String, scn: Long): Unit =
    execute(
      s"UPDATE ${t.silver.target} s LEFT JOIN bronze.batch_raw b ON b.batch_id = ? AND b.source_table = ? " +
        s"AND b.source_pk = s.${t.silver.pkColumn} SET s.is_deleted = 1, s.source_scn = ?, s.loaded_by = 'batch' " +
        "WHERE b.source_pk IS NULL AND s.is_deleted = 0 AND s.source_scn < ?",
      batchId, t.name, scn, scn)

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

  private def advanceWatermark(t: SourceTable, batchId: String): Unit =
    execute(
      """INSERT INTO ops.watermarks (source_table, watermark_ts)
        |SELECT * FROM (SELECT ? AS st, MAX(CAST(payload->>'$.UPDATED_AT' AS DATETIME(3))) AS ts
        |  FROM bronze.batch_raw WHERE batch_id = ? AND source_table = ?) n WHERE ts IS NOT NULL
        |ON DUPLICATE KEY UPDATE watermark_ts = GREATEST(watermark_ts, n.ts)""".stripMargin,
      t.name, batchId, t.name)
}
