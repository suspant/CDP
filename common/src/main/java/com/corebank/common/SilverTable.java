package com.corebank.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Bronze-to-silver rules for each core banking table, used by both the Spark batch and the Flink stream
 * so that the two paths always produce the same silver row.
 */
public enum SilverTable {
    BRANCHES("branch_id", "branch_name", "city", "source_updated_at") {
        @Override String[] clean(Row r) {
            return new String[] {r.id("BRANCH_ID"), r.required("BRANCH_NAME", Cleansing.titleCase(r.get("BRANCH_NAME"))),
                Cleansing.titleCase(r.get("CITY")), Cleansing.timestamp(r.get("UPDATED_AT"))};
        }
    },
    CUSTOMERS("customer_id", "full_name", "national_id", "date_of_birth", "phone", "email", "address", "city",
            "kyc_status", "source_updated_at", "national_id_hash", "phone_hash", "email_hash",
            "national_id_masked", "phone_masked", "email_masked") {
        @Override String[] clean(Row r) {
            String nationalId = r.pii(PiiField.NATIONAL_ID), phone = r.pii(PiiField.PHONE), email = r.pii(PiiField.EMAIL);
            PiiCipher cipher = PiiCipher.fromEnv();
            PiiHash hash = PiiHash.fromEnv();
            return new String[] {r.id("CUSTOMER_ID"), r.required("FULL_NAME", Cleansing.titleCase(r.get("FULL_NAME"))),
                cipher.encrypt("NATIONAL_ID", nationalId), Cleansing.date(r.get("DATE_OF_BIRTH")),
                cipher.encrypt("PHONE", phone), cipher.encrypt("EMAIL", email),
                Cleansing.text(r.get("ADDRESS")), Cleansing.titleCase(r.get("CITY")),
                Cleansing.upper(r.get("KYC_STATUS")), Cleansing.timestamp(r.get("UPDATED_AT")),
                hash.hash(PiiField.NATIONAL_ID, nationalId), hash.hash(PiiField.PHONE, phone), hash.hash(PiiField.EMAIL, email),
                PiiField.NATIONAL_ID.mask(nationalId), PiiField.PHONE.mask(phone), PiiField.EMAIL.mask(email)};
        }
    },
    ACCOUNTS("account_id", "customer_id", "branch_id", "account_type", "currency", "balance", "status", "opened_at",
            "source_updated_at") {
        @Override String[] clean(Row r) {
            return new String[] {r.id("ACCOUNT_ID"), r.id("CUSTOMER_ID"), r.id("BRANCH_ID"),
                Cleansing.upper(r.get("ACCOUNT_TYPE")), r.currency(), r.decimal("BALANCE").toPlainString(),
                r.required("STATUS", Cleansing.upper(r.get("STATUS"))), Cleansing.date(r.get("OPENED_AT")),
                Cleansing.timestamp(r.get("UPDATED_AT"))};
        }
    },
    TRANSACTIONS("txn_id", "account_id", "txn_type", "amount", "currency", "channel", "txn_ts", "status",
            "source_updated_at") {
        @Override String[] clean(Row r) {
            BigDecimal amount = r.decimal("AMOUNT");
            if (amount.signum() <= 0) throw new IllegalArgumentException("AMOUNT must be positive");
            String channel = Cleansing.upper(r.get("CHANNEL"));
            return new String[] {r.id("TXN_ID"), r.id("ACCOUNT_ID"), r.txnType(), amount.toPlainString(), r.currency(),
                channel == null ? "UNKNOWN" : channel, r.required("TXN_TS", Cleansing.timestamp(r.get("TXN_TS"))),
                r.required("STATUS", Cleansing.upper(r.get("STATUS"))), Cleansing.timestamp(r.get("UPDATED_AT"))};
        }
    };

    private static final ObjectMapper JSON = new ObjectMapper();

    public final List<String> columns;

    SilverTable(String... columns) {
        this.columns = List.of(columns);
    }

    /** Throws IllegalArgumentException or DateTimeException, with a readable message, when the row breaks a rule. */
    abstract String[] clean(Row r);

    public String pkColumn() {
        return columns.get(0);
    }

    public String target() {
        return "silver." + name().toLowerCase(java.util.Locale.ROOT);
    }

    /**
     * A row that breaks a rule comes back with rejectReason set. Expects the {@link PiiField} columns encrypted, and
     * throws IllegalStateException if they are plain or the key is wrong: that is a setup error, and rejecting every
     * customer because of it would hide it.
     */
    public SilverRow toSilver(String payload, long scn, boolean deleted, String loadedBy) {
        SilverRow out = new SilverRow();
        out.table = name();
        out.scn = scn;
        out.deleted = deleted;
        out.loadedBy = loadedBy;
        out.payload = payload;
        out.values = new String[columns.size()];
        out.pk = "unknown";
        try {
            Row row = new Row(JSON.readTree(payload));
            out.pk = row.id(pkColumn().toUpperCase(java.util.Locale.ROOT));
            out.values[0] = out.pk;
            // A delete only needs the key. It must succeed even if the row's content would be rejected.
            if (!deleted) out.values = clean(row);
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            String m = String.valueOf(e.getMessage());
            out.rejectReason = m.substring(0, Math.min(m.length(), 255));
        }
        return out;
    }

    /**
     * Upsert that is safe to repeat and safe to run out of order: an older SCN never overwrites a newer one.
     * MySQL evaluates the assignments left to right, so source_scn must stay last.
     */
    public String upsertSql() {
        List<String> all = Stream.concat(columns.stream(), Stream.of("loaded_by", "is_deleted", "source_scn")).toList();
        String t = target();
        String newer = "n.source_scn >= " + t + ".source_scn";
        String values = columns.stream().skip(1)
                .map(c -> c + " = IF(" + newer + " AND n.is_deleted = 0, n." + c + ", " + t + "." + c + ")")
                .collect(Collectors.joining(", "));
        return "INSERT INTO " + t + " (" + String.join(", ", all) + ") VALUES ("
                + IntStream.range(0, all.size()).mapToObj(i -> "?").collect(Collectors.joining(", "))
                + ") AS n ON DUPLICATE KEY UPDATE " + values
                + ", loaded_by = IF(" + newer + ", n.loaded_by, " + t + ".loaded_by)"
                + ", is_deleted = IF(" + newer + ", n.is_deleted, " + t + ".is_deleted)"
                + ", source_scn = GREATEST(n.source_scn, " + t + ".source_scn)";
    }

    public static void bindUpsert(PreparedStatement ps, SilverRow r) throws SQLException {
        int i = 1;
        for (String v : r.values) ps.setString(i++, v);
        ps.setString(i++, r.loadedBy);
        ps.setInt(i++, r.deleted ? 1 : 0);
        ps.setLong(i, r.scn);
    }

    public static final String REJECT_SQL =
            "INSERT INTO silver.rejected_records (source_table, source_pk, source_scn, reason, payload, loaded_by) "
            + "VALUES (?, ?, ?, ?, ?, ?) AS n ON DUPLICATE KEY UPDATE reason = n.reason";

    public static void bindReject(PreparedStatement ps, SilverRow r) throws SQLException {
        ps.setString(1, r.table);
        ps.setString(2, r.pk);
        ps.setLong(3, r.scn);
        ps.setString(4, r.rejectReason);
        ps.setString(5, r.payload);
        ps.setString(6, r.loadedBy);
    }

    /** Typed access to a raw row. */
    static final class Row {
        private final JsonNode node;

        Row(JsonNode node) {
            if (node == null || !node.isObject()) throw new IllegalArgumentException("payload is not a JSON object");
            this.node = node;
        }

        String get(String column) {
            JsonNode v = node.get(column);
            return v == null || v.isNull() ? null : v.asText();
        }

        /** Decrypted and cleaned. */
        String pii(PiiField f) {
            return f.clean(PiiCipher.fromEnv().decrypt(f.name(), get(f.name())));
        }

        String required(String column, String cleaned) {
            if (cleaned == null) throw new IllegalArgumentException(column + " is missing");
            return cleaned;
        }

        String id(String column) {
            String v = required(column, Cleansing.text(get(column)));
            try {
                return Long.toString(new BigDecimal(v).longValueExact());
            } catch (ArithmeticException | NumberFormatException e) {
                throw new IllegalArgumentException(column + " is not a whole number");
            }
        }

        BigDecimal decimal(String column) {
            try {
                return new BigDecimal(required(column, Cleansing.text(get(column))));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(column + " is not a number");
            }
        }

        String currency() {
            String c = Cleansing.upper(get("CURRENCY"));
            if (c == null || !c.matches("[A-Z]{3}")) throw new IllegalArgumentException("CURRENCY is not a 3-letter code");
            return c;
        }

        String txnType() {
            String t = Cleansing.upper(get("TXN_TYPE"));
            if ("C".equals(t) || "CR".equals(t) || "CREDIT".equals(t)) return "CREDIT";
            if ("D".equals(t) || "DR".equals(t) || "DEBIT".equals(t)) return "DEBIT";
            throw new IllegalArgumentException("TXN_TYPE is not recognised");
        }
    }
}
