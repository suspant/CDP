package com.corebank.batch

import java.sql.Timestamp
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{concat, lit}
import org.scalatest.funsuite.AnyFunSuite

class MasterAndGoldSpec extends AnyFunSuite {
  private lazy val spark = SparkSession.builder().master("local[2]").config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC").getOrCreate()

  private type C = (Long, String, String, String, String, String, String, String, String, String, Int)
  private def customer(id: Long, name: String, nid: String = null, dob: String = "1990-01-01", phone: String = null,
      email: String = null, kyc: String = "PENDING", updated: String = "2024-01-01", deleted: Int = 0): C =
    (id, name, nid, dob, phone, email, null, null, kyc, updated, deleted)

  private def build(rows: C*) = {
    val s = spark; import s.implicits._
    val plain = rows.toDF("customer_id", "full_name", "national_id", "date_of_birth", "phone", "email",
      "address", "city", "kyc_status", "source_updated_at", "is_deleted")
    // Stand-ins for the hash and mask that silver holds; the real ones are covered by ProtectionSpec.
    CustomerMaster.build(Seq("national_id", "phone", "email").foldLeft(plain)((d, c) =>
      d.withColumn(c + "_hash", concat(lit("h:"), d(c))).withColumn(c + "_masked", concat(lit("m:"), d(c)))))
  }
  private def xref(r: CustomerMaster.Result) = r.xref.collect().map(x => x.getLong(0) -> x.getLong(1)).toMap

  test("matches chain through different keys, and unrelated customers stay apart") {
    val r = build(customer(3, "A", nid = "N1"), customer(1, "A", nid = "N1", email = "a@x.co"),
      customer(2, "A", email = "a@x.co", phone = "+1"), customer(4, "A", phone = "+1"), customer(9, "Z"))
    assert(xref(r) == Map(1L -> 1L, 2L -> 1L, 3L -> 1L, 4L -> 1L, 9L -> 9L))
    assert(r.review.isEmpty)
  }

  test("different national IDs are never merged and go to review") {
    val r = build(customer(1, "A", nid = "N1", email = "f@x.co"), customer(2, "B", nid = "N2", email = "f@x.co"),
      customer(3, "C", email = "f@x.co"))
    assert(xref(r) == Map(1L -> 1L, 2L -> 2L, 3L -> 3L))
    assert(r.review.count() == 3)
  }

  test("verified values survive over newer unverified ones, and gaps are filled") {
    val r = build(customer(1, "Verified Name", nid = "N1", kyc = "VERIFIED", updated = "2020-01-01"),
      customer(2, "Newer Name", nid = "N1", email = "a@x.co", updated = "2024-01-01"),
      customer(3, "Gone", nid = "N1", deleted = 1))
    val g = r.golden.collect()
    assert(g.length == 1)
    assert(g(0).getAs[String]("full_name") == "Verified Name")
    assert(g(0).getAs[String]("email") == "a@x.co")
    assert(g(0).getAs[String]("email_hash") == "h:a@x.co" && g(0).getAs[String]("email_masked") == "m:a@x.co")
    assert(g(0).getAs[Long]("source_records") == 2)
  }

  test("customer 360 does not multiply balances and keeps currencies apart") {
    val s = spark; import s.implicits._
    def ts(d: String) = Timestamp.valueOf(d + " 12:00:00")
    val golden = Seq((1L, "A", "enc:v1:x", "****1A", "****0101", "a***@x.co"))
      .toDF("golden_id", "full_name", "phone", "national_id_masked", "phone_masked", "email_masked")
    val xref = Seq((1L, 1L), (2L, 1L)).toDF("customer_id", "golden_id")
    val accounts = Seq((10L, 1L, 7L, "USD", BigDecimal(100), "ACTIVE", 0), (11L, 2L, 7L, "USD", BigDecimal(50), "CLOSED", 0),
      (12L, 2L, 7L, "EUR", BigDecimal(5), "ACTIVE", 0), (13L, 2L, 7L, "EUR", BigDecimal(999), "ACTIVE", 1))
      .toDF("account_id", "customer_id", "branch_id", "currency", "balance", "status", "is_deleted")
    val txns = Seq((1L, 10L, "CREDIT", BigDecimal(3), "USD", ts("2024-03-01"), "POSTED", 0),
      (2L, 10L, "CREDIT", BigDecimal(4), "USD", ts("2024-03-02"), "POSTED", 0),
      (3L, 10L, "DEBIT", BigDecimal(1), "USD", ts("2024-03-02"), "POSTED", 0),
      (4L, 10L, "DEBIT", BigDecimal(90), "USD", ts("2024-01-01"), "POSTED", 0),
      (5L, 10L, "DEBIT", BigDecimal(70), "USD", ts("2024-03-02"), "REVERSED", 0),
      (6L, 10L, "CREDIT", BigDecimal(20), "GBP", ts("2024-03-01"), "POSTED", 0)) // foreign currency on a USD account
      .toDF("txn_id", "account_id", "txn_type", "amount", "currency", "txn_ts", "status", "is_deleted")
    val r = GoldMarts.customer360(golden, xref, accounts, txns, ts("2024-03-03")).collect()
      .map(x => x.getAs[String]("currency") -> x).toMap
    def num(cur: String, c: String) = r(cur).getAs[java.math.BigDecimal](c).doubleValue
    assert(r.size == 3)
    assert(num("GBP", "credits_30d") == 20 && num("GBP", "total_balance") == 0)
    assert(r("GBP").getAs[Long]("active_accounts") == 0)
    assert(r("USD").getAs[String]("phone_masked") == "****0101" && !r("USD").schema.fieldNames.contains("phone"))
    assert(num("USD", "total_balance") == 150 && num("EUR", "total_balance") == 5)
    assert(num("USD", "credits_30d") == 7 && num("USD", "debits_30d") == 1)
    assert(r("USD").getAs[Long]("active_accounts") == 1)

    val branches = Seq((7L, "Main")).toDF("branch_id", "branch_name")
    val d = GoldMarts.dailyBranchSummary(branches, accounts, txns).where("business_date = '2024-03-02'").collect()
    assert(d.length == 1 && d(0).getAs[Long]("txn_count") == 2)
    assert(d(0).getAs[java.math.BigDecimal]("net_flow").doubleValue == 3)
  }
}
