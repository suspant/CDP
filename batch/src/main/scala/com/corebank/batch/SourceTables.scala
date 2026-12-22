package com.corebank.batch

import com.corebank.common.SilverTable

/** How each Oracle table is read. Dates are formatted by Oracle so no JVM time zone can shift them. */
final case class SourceTable(silver: SilverTable, plain: Seq[String], dates: Seq[String]) {
  val name: String = silver.name
  val pk: String = silver.pkColumn.toUpperCase

  /** All tables in a run are read AS OF the same SCN, so they are consistent with each other. */
  def query(scn: Long, changedSince: Option[String]): String = {
    val cols = plain ++ dates.map(d => s"TO_CHAR($d, '${SourceTable.format(d)}') AS $d")
    val where = changedSince.fold("")(ts => s" WHERE updated_at > TO_TIMESTAMP('$ts', 'YYYY-MM-DD HH24:MI:SS.FF3')")
    s"(SELECT ${cols.mkString(", ")} FROM core.$name AS OF SCN $scn$where) src"
  }
}

object SourceTable {
  private def format(column: String): String =
    if (Set("DATE_OF_BIRTH", "OPENED_AT")(column)) "YYYY-MM-DD" else "YYYY-MM-DD HH24:MI:SS.FF3"

  val all: Seq[SourceTable] = Seq(
    SourceTable(SilverTable.BRANCHES, Seq("BRANCH_ID", "BRANCH_NAME", "CITY"), Seq("UPDATED_AT")),
    SourceTable(
      SilverTable.CUSTOMERS,
      Seq("CUSTOMER_ID", "FULL_NAME", "NATIONAL_ID", "PHONE", "EMAIL", "ADDRESS", "CITY", "KYC_STATUS"),
      Seq("DATE_OF_BIRTH", "UPDATED_AT")),
    SourceTable(
      SilverTable.ACCOUNTS,
      Seq("ACCOUNT_ID", "CUSTOMER_ID", "BRANCH_ID", "ACCOUNT_TYPE", "CURRENCY", "BALANCE", "STATUS"),
      Seq("OPENED_AT", "UPDATED_AT")),
    SourceTable(
      SilverTable.TRANSACTIONS,
      Seq("TXN_ID", "ACCOUNT_ID", "TXN_TYPE", "AMOUNT", "CURRENCY", "CHANNEL", "STATUS"),
      Seq("TXN_TS", "UPDATED_AT")))
}
