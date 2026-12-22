-- MySQL destination. One schema per layer. All DATETIME values are UTC.
CREATE DATABASE bronze; CREATE DATABASE silver; CREATE DATABASE mdm; CREATE DATABASE gold; CREATE DATABASE ops;

-- National ID, phone and email are never stored in plain text. NATIONAL_ID, PHONE and EMAIL inside bronze and rejected
-- payloads, and the columns of the same name in silver and mdm, hold AES-256-GCM text starting with "enc:v1:".
-- *_hash columns hold a keyed hash for matching and lookup. *_masked columns are safe to show in reports.

-- ============ BRONZE: raw, append-only, schema-on-read. Never cleaned, never updated. ============
CREATE TABLE bronze.batch_raw (
  batch_id     VARCHAR(40)  NOT NULL,
  source_table VARCHAR(30)  NOT NULL,
  source_pk    BIGINT       NOT NULL,
  source_scn   BIGINT       NOT NULL COMMENT 'Oracle SCN the snapshot was read at',
  payload      JSON         NOT NULL,
  ingested_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (batch_id, source_table, source_pk)
);
CREATE TABLE bronze.cdc_raw (
  topic           VARCHAR(100) NOT NULL,
  kafka_partition INT          NOT NULL,
  kafka_offset    BIGINT       NOT NULL,
  source_table    VARCHAR(30)  NOT NULL,
  op              CHAR(1)      NOT NULL COMMENT 'r snapshot, c insert, u update, d delete, ? unreadable',
  source_scn      BIGINT       NOT NULL COMMENT 'Oracle commit SCN',
  payload         JSON         NOT NULL,
  ingested_at     DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (topic, kafka_partition, kafka_offset)
);

-- ============ SILVER: typed, cleaned, one current row per business key. ============
-- Batch and stream both write here. source_scn decides which version wins.
CREATE TABLE silver.branches (
  branch_id         BIGINT PRIMARY KEY,
  branch_name       VARCHAR(100),
  city              VARCHAR(60),
  source_updated_at DATETIME(3),
  is_deleted        TINYINT NOT NULL DEFAULT 0,
  source_scn        BIGINT NOT NULL,
  loaded_by         VARCHAR(10) NOT NULL,
  loaded_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);
CREATE TABLE silver.customers (
  customer_id       BIGINT PRIMARY KEY,
  full_name         VARCHAR(120),
  national_id       VARCHAR(512) CHARACTER SET ascii COLLATE ascii_bin,
  date_of_birth     DATE,
  phone             VARCHAR(512) CHARACTER SET ascii COLLATE ascii_bin,
  email             VARCHAR(1024) CHARACTER SET ascii COLLATE ascii_bin,
  address           VARCHAR(200),
  city              VARCHAR(60),
  kyc_status        VARCHAR(20),
  national_id_hash   CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
  phone_hash         CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
  email_hash         CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
  national_id_masked VARCHAR(20),
  phone_masked       VARCHAR(20),
  email_masked       VARCHAR(130),
  source_updated_at DATETIME(3),
  is_deleted        TINYINT NOT NULL DEFAULT 0,
  source_scn        BIGINT NOT NULL,
  loaded_by         VARCHAR(10) NOT NULL,
  loaded_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);
CREATE TABLE silver.accounts (
  account_id        BIGINT PRIMARY KEY,
  customer_id       BIGINT,
  branch_id         BIGINT,
  account_type      VARCHAR(20),
  currency          CHAR(3),
  balance           DECIMAL(18,2),
  status            VARCHAR(20),
  opened_at         DATE,
  source_updated_at DATETIME(3),
  is_deleted        TINYINT NOT NULL DEFAULT 0,
  source_scn        BIGINT NOT NULL,
  loaded_by         VARCHAR(10) NOT NULL,
  loaded_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  KEY ix_customer (customer_id)
);
CREATE TABLE silver.transactions (
  txn_id            BIGINT PRIMARY KEY,
  account_id        BIGINT,
  txn_type          VARCHAR(10),
  amount            DECIMAL(18,2),
  currency          CHAR(3),
  channel           VARCHAR(20),
  txn_ts            DATETIME(3),
  status            VARCHAR(20),
  source_updated_at DATETIME(3),
  is_deleted        TINYINT NOT NULL DEFAULT 0,
  source_scn        BIGINT NOT NULL,
  loaded_by         VARCHAR(10) NOT NULL,
  loaded_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  KEY ix_account_ts (account_id, txn_ts)
);
CREATE TABLE silver.rejected_records (
  source_table VARCHAR(30)  NOT NULL,
  source_pk    VARCHAR(100) NOT NULL,
  source_scn   BIGINT       NOT NULL,
  reason       VARCHAR(255) NOT NULL,
  payload      JSON         NOT NULL,
  loaded_by    VARCHAR(10)  NOT NULL,
  rejected_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (source_table, source_pk, source_scn)
);

-- ============ MDM: one golden record per real customer. ============
CREATE TABLE mdm.customer_golden (
  golden_id        BIGINT PRIMARY KEY COMMENT 'Lowest customer_id in the matched group',
  full_name        VARCHAR(120), date_of_birth DATE, address VARCHAR(200), city VARCHAR(60),
  kyc_status       VARCHAR(20),
  national_id      VARCHAR(512) CHARACTER SET ascii COLLATE ascii_bin,
  phone            VARCHAR(512) CHARACTER SET ascii COLLATE ascii_bin,
  email            VARCHAR(1024) CHARACTER SET ascii COLLATE ascii_bin,
  national_id_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
  phone_hash       CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
  email_hash       CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
  national_id_masked VARCHAR(20), phone_masked VARCHAR(20), email_masked VARCHAR(130),
  source_records   BIGINT NOT NULL
);
CREATE TABLE mdm.customer_xref (
  customer_id BIGINT PRIMARY KEY,
  golden_id   BIGINT NOT NULL,
  KEY ix_golden (golden_id)
);
CREATE TABLE mdm.steward_review (
  customer_id BIGINT PRIMARY KEY,
  match_group BIGINT NOT NULL,
  reason      VARCHAR(255) NOT NULL
);

-- ============ GOLD: business-ready. rt_* tables are written by Flink, the rest by Spark. ============
CREATE TABLE gold.customer_360 (
  golden_id       BIGINT NOT NULL,
  currency        CHAR(3) NOT NULL,
  full_name       VARCHAR(120),
  national_id_masked VARCHAR(20),
  phone_masked    VARCHAR(20),
  email_masked    VARCHAR(130),
  active_accounts BIGINT NOT NULL,
  total_balance   DECIMAL(28,2) NOT NULL,
  credits_30d     DECIMAL(28,2) NOT NULL,
  debits_30d      DECIMAL(28,2) NOT NULL,
  last_txn_ts     DATETIME(3),
  PRIMARY KEY (golden_id, currency)
);
CREATE TABLE gold.daily_branch_summary (
  business_date DATE NOT NULL COMMENT 'UTC date',
  branch_id     BIGINT NOT NULL,
  currency      CHAR(3) NOT NULL,
  branch_name   VARCHAR(100),
  txn_count     BIGINT NOT NULL,
  total_credit  DECIMAL(28,2) NOT NULL,
  total_debit   DECIMAL(28,2) NOT NULL,
  net_flow      DECIMAL(28,2) NOT NULL,
  PRIMARY KEY (business_date, branch_id, currency)
);
CREATE TABLE gold.rt_channel_activity_1m (
  window_start DATETIME(3) NOT NULL,
  channel      VARCHAR(20) NOT NULL,
  currency     CHAR(3) NOT NULL,
  txn_count    BIGINT NOT NULL,
  total_amount DECIMAL(28,2) NOT NULL,
  updated_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (window_start, channel, currency)
);
CREATE TABLE gold.rt_fraud_alerts (
  txn_id      BIGINT NOT NULL,
  rule_name   VARCHAR(30) NOT NULL,
  account_id  BIGINT NOT NULL,
  amount      DECIMAL(18,2) NOT NULL,
  currency    CHAR(3) NOT NULL,
  detail      VARCHAR(255) NOT NULL,
  detected_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (txn_id, rule_name)
);

-- ============ OPS: pipeline bookkeeping. ============
CREATE TABLE ops.batch_runs (
  batch_id     VARCHAR(40) PRIMARY KEY,
  mode         VARCHAR(12) NOT NULL,
  snapshot_scn BIGINT NOT NULL,
  status       VARCHAR(10) NOT NULL,
  rows_read    BIGINT,
  error        VARCHAR(1000),
  started_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  finished_at  DATETIME(3)
);
CREATE TABLE ops.watermarks (
  source_table  VARCHAR(30) PRIMARY KEY,
  watermark_ts  DATETIME(3) NOT NULL COMMENT 'Highest updated_at loaded so far'
);
