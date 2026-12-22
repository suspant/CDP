package com.corebank.batch

import java.sql.Timestamp
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

object GoldMarts {
  private def live(df: DataFrame) = df.where(col("is_deleted") === 0)
  private def posted(txns: DataFrame) = live(txns).where(col("status") === "POSTED")
  private def total(when_ : Column): Column = coalesce(sum(when(when_, col("amount"))), lit(0)).cast("decimal(28,2)")

  /** One row per golden customer and currency. Currencies are never added together. */
  def customer360(golden: DataFrame, xref: DataFrame, accounts: DataFrame, txns: DataFrame, asOf: Timestamp): DataFrame = {
    val recent = col("txn_ts") >= lit(asOf) - expr("INTERVAL 30 DAYS") && col("txn_ts") <= lit(asOf)
    // Summed per account first, so joining to accounts cannot multiply balances.
    val perAccount = posted(txns).groupBy("account_id").agg(
      total(recent && col("txn_type") === "CREDIT").as("credits"),
      total(recent && col("txn_type") === "DEBIT").as("debits"),
      max("txn_ts").as("last_txn_ts"))
    live(accounts).join(xref, "customer_id").join(perAccount, Seq("account_id"), "left")
      .groupBy("golden_id", "currency").agg(
        count(when(col("status") === "ACTIVE", 1)).as("active_accounts"),
        sum("balance").cast("decimal(28,2)").as("total_balance"),
        coalesce(sum("credits"), lit(0)).cast("decimal(28,2)").as("credits_30d"),
        coalesce(sum("debits"), lit(0)).cast("decimal(28,2)").as("debits_30d"),
        max("last_txn_ts").as("last_txn_ts"))
      .join(golden.select("golden_id", "full_name"), "golden_id")
  }

  def dailyBranchSummary(branches: DataFrame, accounts: DataFrame, txns: DataFrame): DataFrame =
    posted(txns)
      .join(accounts.select("account_id", "branch_id"), "account_id")
      .groupBy(to_date(col("txn_ts")).as("business_date"), col("branch_id"), col("currency")).agg(
        count(lit(1)).as("txn_count"),
        total(col("txn_type") === "CREDIT").as("total_credit"),
        total(col("txn_type") === "DEBIT").as("total_debit"))
      .withColumn("net_flow", col("total_credit") - col("total_debit"))
      .join(branches.select("branch_id", "branch_name"), Seq("branch_id"), "left")
}
