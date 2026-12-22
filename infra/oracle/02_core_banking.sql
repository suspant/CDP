-- Core banking source schema and sample data.
-- The data is deliberately messy: it exercises cleansing, rejection and customer matching.
-- All names and numbers are made up. TIMESTAMP columns hold UTC.
WHENEVER SQLERROR EXIT FAILURE
SET DEFINE OFF
ALTER SESSION SET CONTAINER = FREEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = core;

CREATE TABLE branches (
  branch_id   NUMBER(10)    PRIMARY KEY,
  branch_name VARCHAR2(100) NOT NULL,
  city        VARCHAR2(60),
  updated_at  TIMESTAMP(3)  DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL
);
CREATE TABLE customers (
  customer_id   NUMBER(10)    PRIMARY KEY,
  full_name     VARCHAR2(120),
  national_id   VARCHAR2(40),
  date_of_birth DATE,
  phone         VARCHAR2(40),
  email         VARCHAR2(120),
  address       VARCHAR2(200),
  city          VARCHAR2(60),
  kyc_status    VARCHAR2(20),
  updated_at    TIMESTAMP(3)  DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL
);
CREATE TABLE accounts (
  account_id   NUMBER(12)   PRIMARY KEY,
  customer_id  NUMBER(10)   NOT NULL REFERENCES customers,
  branch_id    NUMBER(10)   NOT NULL REFERENCES branches,
  account_type VARCHAR2(20) NOT NULL,
  currency     VARCHAR2(3)  NOT NULL,
  balance      NUMBER(18,2) NOT NULL,
  status       VARCHAR2(20) NOT NULL,
  opened_at    DATE,
  updated_at   TIMESTAMP(3) DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL
);
CREATE TABLE transactions (
  txn_id     NUMBER(15)   PRIMARY KEY,
  account_id NUMBER(12)   NOT NULL REFERENCES accounts,
  txn_type   VARCHAR2(10) NOT NULL,
  amount     NUMBER(18,2) NOT NULL,
  currency   VARCHAR2(3)  NOT NULL,
  channel    VARCHAR2(20),
  txn_ts     TIMESTAMP(3) NOT NULL,
  status     VARCHAR2(20) NOT NULL,
  updated_at TIMESTAMP(3) DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL
);

-- The incremental batch filters on updated_at, so it must be indexed and always maintained.
CREATE INDEX ix_customers_upd ON customers(updated_at);
CREATE INDEX ix_accounts_upd ON accounts(updated_at);
CREATE INDEX ix_transactions_upd ON transactions(updated_at);

CREATE TRIGGER trg_branches_upd BEFORE UPDATE ON branches FOR EACH ROW
BEGIN :NEW.updated_at := SYS_EXTRACT_UTC(SYSTIMESTAMP); END;
/
CREATE TRIGGER trg_customers_upd BEFORE UPDATE ON customers FOR EACH ROW
BEGIN :NEW.updated_at := SYS_EXTRACT_UTC(SYSTIMESTAMP); END;
/
CREATE TRIGGER trg_accounts_upd BEFORE UPDATE ON accounts FOR EACH ROW
BEGIN :NEW.updated_at := SYS_EXTRACT_UTC(SYSTIMESTAMP); END;
/
CREATE TRIGGER trg_transactions_upd BEFORE UPDATE ON transactions FOR EACH ROW
BEGIN :NEW.updated_at := SYS_EXTRACT_UTC(SYSTIMESTAMP); END;
/

-- CDC needs every column in the redo record, not only the changed ones.
ALTER TABLE branches     ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE customers    ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE accounts     ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE transactions ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- FLASHBACK lets the batch read all tables as of one SCN.
GRANT SELECT, FLASHBACK ON branches     TO etl;
GRANT SELECT, FLASHBACK ON customers    TO etl;
GRANT SELECT, FLASHBACK ON accounts     TO etl;
GRANT SELECT, FLASHBACK ON transactions TO etl;

INSERT INTO branches (branch_id, branch_name, city) VALUES (1, 'Main Branch', 'Northport');
INSERT INTO branches (branch_id, branch_name, city) VALUES (2, 'Lakeside Branch', 'Lakeside City');
INSERT INTO branches (branch_id, branch_name, city) VALUES (3, ' east branch ', 'eastvale');

-- 101 + 102: same national ID written differently             -> one golden customer
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (101, '  asha   SAMPLE ', 'NID-1001-A', DATE '1988-04-12', '+1 555-010-0101', 'Asha@Example.com ', '1 Test Road', 'northport', 'VERIFIED');
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (102, 'Asha Sample', 'nid1001a', DATE '1988-04-12', NULL, NULL, '2 New Road', 'Northport', 'pending');
-- 103 + 104: same email and birth date, one has no national ID -> one golden customer
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (103, 'Bikash Demo', 'NID-1002', DATE '1975-11-30', '5550100103', 'bikash@example.com', '3 Test Road', 'Lakeside City', 'VERIFIED');
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (104, 'B. Demo', NULL, DATE '1975-11-30', NULL, 'BIKASH@example.com', NULL, 'Lakeside City', 'PENDING');
-- 105 + 106: same email and birth date, different national IDs -> kept apart, sent for review
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (105, 'Chandra Twin', 'NID-1005', DATE '2001-02-03', '5550100105', 'family@example.com', '5 Test Road', 'Northport', 'VERIFIED');
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (106, 'Deepa Twin', 'NID-1006', DATE '2001-02-03', '5550100105', 'family@example.com', '5 Test Road', 'Northport', 'VERIFIED');
-- 107: invalid email is blanked. 108: no name -> rejected
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (107, 'Ekta Example', 'NID-1007', DATE '1969-07-20', '5550100107', 'not-an-email', '7 Test Road', 'Eastvale', 'VERIFIED');
INSERT INTO customers (customer_id, full_name, national_id, date_of_birth, phone, email, address, city, kyc_status) VALUES (108, '   ', 'NID-1008', DATE '1990-01-01', '5550100108', NULL, NULL, 'Northport', 'PENDING');

INSERT INTO accounts (account_id, customer_id, branch_id, account_type, currency, balance, status, opened_at) VALUES (5001, 101, 1, 'SAVINGS', 'USD', 150000, 'ACTIVE', DATE '2020-01-15');
INSERT INTO accounts (account_id, customer_id, branch_id, account_type, currency, balance, status, opened_at) VALUES (5002, 102, 2, 'current', 'usd', 50000, 'active', DATE '2023-06-01');
INSERT INTO accounts (account_id, customer_id, branch_id, account_type, currency, balance, status, opened_at) VALUES (5003, 103, 2, 'SAVINGS', 'USD', 72000.50, 'ACTIVE', DATE '2019-03-10');
INSERT INTO accounts (account_id, customer_id, branch_id, account_type, currency, balance, status, opened_at) VALUES (5004, 104, 2, 'SAVINGS', 'EUR', 900, 'ACTIVE', DATE '2024-08-20');
INSERT INTO accounts (account_id, customer_id, branch_id, account_type, currency, balance, status, opened_at) VALUES (5005, 105, 1, 'SAVINGS', 'USD', 10000, 'ACTIVE', DATE '2022-02-03');
INSERT INTO accounts (account_id, customer_id, branch_id, account_type, currency, balance, status, opened_at) VALUES (5006, 106, 1, 'SAVINGS', 'USD', 12000, 'ACTIVE', DATE '2022-02-03');
INSERT INTO accounts (account_id, customer_id, branch_id, account_type, currency, balance, status, opened_at) VALUES (5007, 107, 3, 'SAVINGS', 'USD', 0, 'CLOSED', DATE '2015-05-05');

-- 200 transactions over the last 20 days, plus two bad ones that must be rejected.
INSERT INTO transactions (txn_id, account_id, txn_type, amount, currency, channel, txn_ts, status)
SELECT 900000 + LEVEL,
       5001 + MOD(LEVEL, 6),
       CASE MOD(LEVEL, 3) WHEN 0 THEN 'C' WHEN 1 THEN 'DEBIT' ELSE 'credit' END,
       100 + MOD(LEVEL * 37, 900),
       CASE MOD(LEVEL, 6) WHEN 3 THEN 'EUR' ELSE 'USD' END,
       CASE MOD(LEVEL, 4) WHEN 0 THEN 'ATM' WHEN 1 THEN 'mobile' WHEN 2 THEN 'BRANCH' END,
       CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) - NUMTODSINTERVAL(MOD(LEVEL, 20), 'DAY') AS TIMESTAMP(3)),
       'POSTED'
FROM dual CONNECT BY LEVEL <= 200;
INSERT INTO transactions (txn_id, account_id, txn_type, amount, currency, channel, txn_ts, status) VALUES (900901, 5001, 'DEBIT', -50, 'USD', 'ATM', SYS_EXTRACT_UTC(SYSTIMESTAMP), 'POSTED');
INSERT INTO transactions (txn_id, account_id, txn_type, amount, currency, channel, txn_ts, status) VALUES (900902, 5001, 'XX', 50, 'USD', 'ATM', SYS_EXTRACT_UTC(SYSTIMESTAMP), 'POSTED');
COMMIT;
