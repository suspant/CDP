package com.corebank.batch

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/**
 * Master data management for customers: match records of the same person, then keep the best value per field.
 *
 * Two records match when they share any one of:
 *   - national ID
 *   - email and date of birth
 *   - phone, date of birth and name
 * Matches chain (A=B, B=C gives one group). Two different national IDs are never merged: such a group is split
 * by national ID, members without one stand alone, and all are listed for a data steward to review.
 *
 * National ID, phone and email are compared by their keyed hash. Nothing here decrypts them.
 */
object CustomerMaster {
  final case class Result(golden: DataFrame, xref: DataFrame, review: DataFrame)

  private val Attributes =
    Seq("full_name", "national_id", "date_of_birth", "phone", "email", "address", "city", "kyc_status",
      "national_id_hash", "phone_hash", "email_hash", "national_id_masked", "phone_masked", "email_masked")

  def build(customers: DataFrame): Result = {
    val c = customers.where(col("is_deleted") === 0).localCheckpoint()

    val groups = connectedGroups(c).join(c.select("customer_id", "national_id_hash"), "customer_id")
    val conflicts = groups.groupBy("match_group").agg(countDistinct("national_id_hash").as("ids"))
    val resolved = groups.join(conflicts, "match_group")
    val withinId = org.apache.spark.sql.expressions.Window.partitionBy("match_group", "national_id_hash")
    val xref = resolved.select(
      col("customer_id"),
      when(col("ids") <= 1, col("match_group"))
        .when(col("national_id_hash").isNull, col("customer_id"))
        .otherwise(min("customer_id").over(withinId)).as("golden_id")).localCheckpoint()
    val review = resolved.where(col("ids") > 1).select(
      col("customer_id"), col("match_group"),
      concat(lit("Matched on contact details, but the group has "), col("ids"), lit(" national IDs")).as("reason"))

    // Survivorship: a verified record beats an unverified one, then the most recent, then the lowest ID.
    val rank = struct(
      coalesce(col("kyc_status") === "VERIFIED", lit(false)), col("source_updated_at"), -col("customer_id"))
    def best(name: String): Column = max(when(col(name).isNotNull, struct(rank.as("r"), col(name).as("v"))))("v").as(name)
    val golden = c.join(xref, "customer_id").groupBy("golden_id")
      .agg(count(lit(1)).as("source_records"), Attributes.map(best): _*)

    Result(golden, xref, review)
  }

  /** Spreads the lowest customer_id through shared keys until nothing changes. Avoids an all-pairs comparison. */
  private def connectedGroups(c: DataFrame): DataFrame = {
    def key(prefix: String, cols: String*): Column =
      when(cols.map(col(_).isNotNull).reduce(_ && _), concat_ws("|", lit(prefix) +: cols.map(col(_).cast("string")): _*))
    val edges = c.select(col("customer_id"), explode(array(
      key("ID", "national_id_hash"),
      key("EMAIL", "email_hash", "date_of_birth"),
      key("PHONE", "phone_hash", "date_of_birth", "full_name"))).as("key"))
      .where(col("key").isNotNull).localCheckpoint()

    var labels = c.select(col("customer_id"), col("customer_id").as("match_group")).localCheckpoint()
    var changed = true
    while (changed) {
      val perKey = edges.join(labels, "customer_id").groupBy("key").agg(min("match_group").as("low"))
      val perCustomer = edges.join(perKey, "key").groupBy("customer_id").agg(min("low").as("low"))
      val next = labels.join(perCustomer, Seq("customer_id"), "left")
        .select(col("customer_id"), col("match_group").as("old"),
          least(col("match_group"), col("low")).as("match_group")).localCheckpoint()
      changed = !next.where(col("old") =!= col("match_group")).isEmpty
      labels = next.drop("old")
    }
    labels
  }
}
