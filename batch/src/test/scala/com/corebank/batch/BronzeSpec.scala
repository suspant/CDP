package com.corebank.batch

import java.nio.file.Files
import java.sql.Timestamp
import com.corebank.common.BronzeTables
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class BronzeSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val root = SparkSession.builder().master("local[2]").config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").getOrCreate()
  override def afterAll(): Unit = root.stop()

  private var spark: SparkSession = _

  /** An empty lake. A new session, because a session keeps the first catalog it opens. */
  private def newBronze() = {
    spark = root.newSession()
    val dir = Files.createTempDirectory("bronze")
    new Bronze(spark, new BronzeTables.Config(s"jdbc:sqlite:$dir/catalog.db", "", "", s"$dir/warehouse"))
  }
  private def run(n: Int) = BatchRun(s"run$n", Timestamp.valueOf(s"2024-03-0$n 01:02:03.456"), n * 100L)
  private def customers(rows: (Long, String, String)*) = {
    val s = spark; import s.implicits._
    rows.toDF("CUSTOMER_ID", "FULL_NAME", "UPDATED_AT").repartition(2)
  }

  test("keeps every run as received and reads back only the run asked for") {
    val bronze = newBronze()
    bronze.append(run(1), "CUSTOMERS", "CUSTOMER_ID", customers((1L, " a ", "2024-01-01 00:00:00.000"), (2L, null, "2024-01-02 00:00:00.000")))
    bronze.append(run(1), "BRANCHES", "CUSTOMER_ID", customers((1L, "b", "2025-01-01 00:00:00.000")))
    bronze.append(run(2), "CUSTOMERS", "CUSTOMER_ID", customers((1L, "a2", "2024-01-03 00:00:00.000"))) // same key read again

    val first = bronze.rows(run(1), "CUSTOMERS").orderBy("source_pk").collect()
    assert(first.map(_.getAs[String]("payload")).toSeq == Seq(
      """{"CUSTOMER_ID":"1","FULL_NAME":" a ","UPDATED_AT":"2024-01-01 00:00:00.000"}""",
      """{"CUSTOMER_ID":"2","UPDATED_AT":"2024-01-02 00:00:00.000"}"""))
    assert(first.forall(_.getAs[Long]("source_scn") == 100L))
    assert(bronze.rows(run(2), "CUSTOMERS").count() == 1)
    assert(bronze.maxUpdatedAt(run(1), "CUSTOMERS").contains("2024-01-02 00:00:00.000"))
    assert(bronze.maxUpdatedAt(run(2), "BRANCHES").isEmpty)
  }

  test("an empty read is stored as nothing") {
    val bronze = newBronze()
    bronze.append(run(1), "CUSTOMERS", "CUSTOMER_ID", customers())
    assert(bronze.rows(run(1), "CUSTOMERS").count() == 0)
  }

  test("maintenance merges files and keeps every row") {
    val bronze = newBronze()
    (1 to 6).foreach(i => bronze.append(run(1), "CUSTOMERS", "CUSTOMER_ID", customers((i.toLong, "x", "2024-01-01 00:00:00.000"))))
    def files = spark.table("lake.bronze.batch_raw.files").count()
    val before = files
    bronze.maintain(keepDays = 0)
    assert(files < before)
    assert(spark.table("lake.bronze.batch_raw.snapshots").count() == 1)
    assert(bronze.rows(run(1), "CUSTOMERS").count() == 6)
  }
}
