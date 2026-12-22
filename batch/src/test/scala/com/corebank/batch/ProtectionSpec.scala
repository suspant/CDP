package com.corebank.batch

import com.corebank.common.{PiiCipher, SilverTable}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{struct, to_json}
import org.scalatest.funsuite.AnyFunSuite

class ProtectionSpec extends AnyFunSuite {
  test("raw source rows are encrypted before bronze and still match after cleaning") {
    val spark = SparkSession.builder().master("local[2]").config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    val s = spark; import s.implicits._
    val raw = Seq(
      ("101", "asha sample", "NID-1001-A", "+1 555-010-0101", "Asha@Example.com ", "1988-04-12"),
      ("102", "Asha Sample", "nid1001a", null, null, "1988-04-12"),
      ("103", "Bikash Demo", null, "5550100103", "bikash@example.com", "1975-11-30"),
      ("104", "B. Demo", null, null, "BIKASH@example.com", "1975-11-30"),
      ("105", "Cy Demo", null, "555 010 0109", null, "1980-01-01"),
      ("106", "cy demo", null, "+15550100109", null, "1980-01-01"))
      .toDF("CUSTOMER_ID", "FULL_NAME", "NATIONAL_ID", "PHONE", "EMAIL", "DATE_OF_BIRTH")

    val payloads = Protection.encryptPii(raw).select(to_json(struct("*"))).as[String].collect()
    assert(!payloads.exists(p => Seq("1001", "0101", "0103", "0109", "xample.com").exists(p.contains)))

    val cols = SilverTable.CUSTOMERS.columns
    val silver = payloads.map(p => SilverTable.CUSTOMERS.toSilver(p, 1, false, "batch")).toSeq
    assert(silver.forall(_.valid))
    val df = cols.toArray(Array.empty[String]).zipWithIndex.foldLeft(silver.map(_.values).toDF("v")) {
      case (d, (c, i)) => d.withColumn(c, d("v")(i)) }
      .withColumn("customer_id", $"customer_id".cast("long")).withColumn("is_deleted", org.apache.spark.sql.functions.lit(0))
    val r = CustomerMaster.build(df)
    val xref = r.xref.collect().map(x => x.getLong(0) -> x.getLong(1)).toMap
    assert(xref == Map(101L -> 101L, 102L -> 101L, 103L -> 103L, 104L -> 103L, 105L -> 105L, 106L -> 105L))

    val g = r.golden.where("golden_id = 101").collect().head
    assert(PiiCipher.fromEnv.decrypt("PHONE", g.getAs[String]("phone")) == "+15550100101")
    assert(g.getAs[String]("phone_masked") == "****0101")
    assert(g.getAs[String]("national_id_masked") == "****1A")
  }
}
