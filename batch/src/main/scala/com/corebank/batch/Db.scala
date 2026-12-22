package com.corebank.batch

import java.sql.{Connection, DriverManager, PreparedStatement, SQLException}
import java.util.Properties
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

final case class DbConfig(url: String, user: String, password: String, driver: String) {
  def connect(): Connection = {
    Class.forName(driver)
    DriverManager.getConnection(url, user, password)
  }
  def props: Properties = {
    val p = new Properties()
    p.setProperty("user", user); p.setProperty("password", password); p.setProperty("driver", driver)
    p.setProperty("fetchsize", "5000"); p.setProperty("batchsize", "1000")
    p
  }
}

object Db {
  private def env(name: String): String =
    sys.env.getOrElse(name, sys.error(s"Environment variable $name is not set"))

  def oracle: DbConfig =
    DbConfig(env("ORACLE_URL"), env("ORACLE_USER"), env("ORACLE_PASSWORD"), "oracle.jdbc.OracleDriver")
  def mysql: DbConfig = DbConfig(
    env("MYSQL_URL") + "/ops?rewriteBatchedStatements=true&connectionTimeZone=UTC&characterEncoding=UTF-8",
    env("MYSQL_USER"), env("MYSQL_PASSWORD"), "com.mysql.cj.jdbc.Driver")

  def using[A](db: DbConfig)(f: Connection => A): A = {
    val c = db.connect()
    try f(c) finally c.close()
  }

  def execute(c: Connection, sql: String, args: Any*): Int = {
    val ps = c.prepareStatement(sql)
    try {
      args.zipWithIndex.foreach { case (a, i) => ps.setObject(i + 1, a) }
      ps.executeUpdate()
    } finally ps.close()
  }

  def queryOne(c: Connection, sql: String, args: Any*): Option[String] = {
    val ps = c.prepareStatement(sql)
    try {
      args.zipWithIndex.foreach { case (a, i) => ps.setObject(i + 1, a) }
      val rs = ps.executeQuery()
      if (rs.next()) Option(rs.getString(1)) else None
    } finally ps.close()
  }

  /** Repeats the write on a deadlock: the Flink job upserts into the same silver tables. Statements are idempotent. */
  def writeBatches[A](db: DbConfig, sql: String, rows: Iterator[A])(bind: (PreparedStatement, A) => Unit): Unit =
    if (rows.hasNext) using(db) { c =>
      val ps = c.prepareStatement(sql)
      rows.grouped(1000).foreach { chunk =>
        def attempt(left: Int): Unit =
          try {
            chunk.foreach { r => bind(ps, r); ps.addBatch() }
            ps.executeBatch()
          } catch {
            case e: SQLException if left > 0 && Set("40001", "41000")(e.getSQLState) =>
              ps.clearBatch(); Thread.sleep(200); attempt(left - 1)
          }
        attempt(5)
      }
    }

  /**
   * Replaces whole tables in one transaction, so readers never see an empty or half-built result.
   * Spark first writes a staging copy in parallel; only the final copy holds the transaction.
   */
  def publish(db: DbConfig, tables: Seq[(DataFrame, String)]): Unit = {
    def staging(t: String) = t.replace(".", ".stg_")
    tables.foreach { case (df, t) => df.write.mode(SaveMode.Overwrite).jdbc(db.url, staging(t), db.props) }
    using(db) { c =>
      c.setAutoCommit(false)
      try {
        tables.foreach { case (df, t) =>
          val cols = df.columns.mkString(", ")
          execute(c, s"DELETE FROM $t")
          execute(c, s"INSERT INTO $t ($cols) SELECT $cols FROM ${staging(t)}")
        }
        c.commit()
      } catch { case e: Throwable => c.rollback(); throw e }
      c.setAutoCommit(true)
      tables.foreach { case (_, t) => execute(c, s"DROP TABLE ${staging(t)}") }
    }
  }

  def read(spark: SparkSession, db: DbConfig, table: String): DataFrame = spark.read.jdbc(db.url, table, db.props)
}
