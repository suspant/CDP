package com.corebank.batch

import java.sql.Timestamp
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

object GoldMarts {
  private def live(df: DataFrame) = df.where(col("is_deleted") === 0)
  private def posted(txns: DataFrame) = live(txns).where(col("status") === "POSTED")
  private def total(when_ : Column): Column = coalesce(sum(when(when_, col("amount"))), lit(0)).cast("decimal(28,2)")

  /** One row per golden customer and currency, with contact details masked. Currencies are never added together. */
  def customer360(golden: DataFrame, xref: DataFrame, accounts: DataFrame, txns: DataFrame, asOf: Timestamp): DataFrame = {
    val recent = col("txn_ts") >= lit(asOf) - expr("INTERVAL 30 DAYS") && col("txn_ts") <= lit(asOf)
    val owned = live(accounts).join(xref, "customer_id")
    val balances = owned.groupBy("golden_id", "currency").agg(
      count(when(col("status") === "ACTIVE", 1)).as("active_accounts"),
      sum("balance").as("total_balance"))
    // Grouped by the transaction's own currency, which can differ from the account's.
    val activity = posted(txns).join(owned.select("account_id", "golden_id"), "account_id")
      .groupBy("golden_id", "currency").agg(
        total(recent && col("txn_type") === "CREDIT").as("credits_30d"),
        total(recent && col("txn_type") === "DEBIT").as("debits_30d"),
        max("txn_ts").as("last_txn_ts"))
    def money(name: String): Column = coalesce(col(name), lit(0)).cast("decimal(28,2)").as(name)
    balances.join(activity, Seq("golden_id", "currency"), "full_outer")
      .select(col("golden_id"), col("currency"), coalesce(col("active_accounts"), lit(0L)).as("active_accounts"),
        money("total_balance"), money("credits_30d"), money("debits_30d"), col("last_txn_ts"))
      .join(golden.select("golden_id", "full_name", "national_id_masked", "phone_masked", "email_masked"), "golden_id")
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
