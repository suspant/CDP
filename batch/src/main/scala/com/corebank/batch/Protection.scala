package com.corebank.batch

import com.corebank.common.{PiiCipher, PiiField}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, udf}

object Protection {
  /** Encrypts the personal columns of a raw source table. Apply it before the rows are written anywhere. */
  def encryptPii(raw: DataFrame): DataFrame =
    raw.columns.filter(PiiField.isPii).foldLeft(raw) { (df, c) =>
      val encrypt = udf((v: String) => PiiCipher.fromEnv().encrypt(c, v))
      df.withColumn(c, encrypt(col(c).cast("string")))
    }
}
