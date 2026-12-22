package com.corebank.streaming;

import static org.junit.jupiter.api.Assertions.*;

import com.corebank.common.PiiCipher;
import com.corebank.common.SilverTable;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class StreamingFunctionsTest {
    private static Txn txn(long id, long account, String amount, long ts) {
        Txn t = new Txn();
        t.txnId = id;
        t.accountId = account;
        t.amount = new BigDecimal(amount);
        t.currency = "USD";
        t.channel = "ATM";
        t.tsMs = ts;
        return t;
    }

    @Test
    void fraudRulesFireAndStateIsReleased() throws Exception {
        try (var h = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new FraudRules(new BigDecimal("1000"), 2)), (Txn t) -> t.accountId, Types.LONG)) {
            h.open();
            h.processElement(txn(1, 1, "1000", 0), 0);
            h.processElement(txn(2, 1, "5", 10_000), 10_000);
            h.processElement(txn(3, 2, "5", 11_000), 11_000);   // another account
            h.processElement(txn(4, 1, "5", 20_000), 20_000);   // third within a minute
            h.processElement(txn(5, 1, "5", 75_000), 75_000);   // only one other is still recent
            List<String> fired = h.extractOutputValues().stream().map(a -> a.txnId + a.rule).toList();
            assertEquals(List.of("1HIGH_AMOUNT", "4HIGH_VELOCITY"), fired);
            h.processWatermark(200_000);
            assertEquals(0, h.numKeyedStateEntries());
        }
    }

    private static CdcEvent read(String value) {
        List<CdcEvent> out = new ArrayList<>();
        new CdcEventDeserializer().deserialize(
                new ConsumerRecord<>("corebank.CORE.CUSTOMERS", 1, 42, null, value.getBytes(StandardCharsets.UTF_8)),
                new Collector<>() {
                    @Override public void collect(CdcEvent e) { out.add(e); }
                    @Override public void close() {}
                });
        return out.get(0);
    }

    @Test
    void readsDebeziumEnvelopes() {
        CdcEvent u = read("{\"op\":\"u\",\"before\":{\"CUSTOMER_ID\":1},\"after\":{\"CUSTOMER_ID\":1,\"CITY\":\"X\"},"
                + "\"source\":{\"scn\":\"5\",\"commit_scn\":\"9\",\"ts_ms\":123}}");
        assertEquals("CUSTOMERS", u.table);
        assertEquals(9, u.scn);
        assertEquals(123, u.tsMs);
        assertTrue(u.row.contains("CITY"));
        CdcEvent r = read("{\"op\":\"r\",\"before\":null,\"after\":{\"CUSTOMER_ID\":1},\"source\":{\"scn\":\"5\",\"commit_scn\":null}}");
        assertEquals(5, r.scn);
        CdcEvent d = read("{\"op\":\"d\",\"before\":{\"CUSTOMER_ID\":3},\"after\":null,\"source\":{\"commit_scn\":\"7\"}}");
        assertTrue(d.row.contains("3"));
    }

    @Test
    void unreadableMessageIsKeptNotThrown() {
        CdcEvent e = read("{broken \"json");
        assertEquals("?", e.op);
        assertFalse(e.envelope.contains("broken"));
        String stored = e.envelope.substring(1, e.envelope.length() - 1); // a JSON string
        assertEquals("{broken \"json", PiiCipher.fromEnv().decrypt(PiiCipher.MESSAGE, stored));
    }

    private static final String CUSTOMER = "{\"CUSTOMER_ID\":1,\"FULL_NAME\":\"asha sample\",\"NATIONAL_ID\":\"%s\","
            + "\"DATE_OF_BIRTH\":577065600000,\"PHONE\":\"%s\",\"EMAIL\":\"%s\",\"CITY\":\"northport\"}";

    private static CdcEvent customer(String nationalId, String phone, String email) {
        String row = CUSTOMER.formatted(nationalId, phone, email);
        return read("{\"op\":\"u\",\"before\":" + row + ",\"after\":" + row + ",\"source\":{\"commit_scn\":\"9\"}}");
    }

    @Test
    void personalColumnsAreEncryptedWhetherOrNotTheConnectorDidIt() {
        PiiCipher c = PiiCipher.fromEnv();
        CdcEvent plain = customer("NID-1001-A", "+1 555-010-0101", "Asha@Example.com");
        for (String s : List.of(plain.row, plain.envelope)) {
            assertFalse(s.contains("1001") || s.contains("0101") || s.contains("Example"), s);
        }
        CdcEvent encrypted = customer(c.encrypt("NATIONAL_ID", "NID-1001-A"), c.encrypt("PHONE", "+1 555-010-0101"),
                c.encrypt("EMAIL", "Asha@Example.com"));
        assertEquals(encrypted.row, plain.row);
        assertEquals(encrypted.envelope, plain.envelope);
    }

    @Test
    void batchAndStreamGiveTheSameProtectedRow() {
        PiiCipher c = PiiCipher.fromEnv();
        String batch = CUSTOMER.replace("577065600000", "\"1988-04-15\"").formatted(c.encrypt("NATIONAL_ID", "NID-1001-A"),
                c.encrypt("PHONE", "+1 555-010-0101"), c.encrypt("EMAIL", "Asha@Example.com"));
        String[] fromStream = SilverTable.CUSTOMERS.toSilver(
                customer("NID-1001-A", "+1 555-010-0101", "Asha@Example.com").row, 9, false, "stream").values;
        assertArrayEquals(SilverTable.CUSTOMERS.toSilver(batch, 9, false, "batch").values, fromStream);
        assertNotNull(fromStream[SilverTable.CUSTOMERS.columns.indexOf("phone_hash")]);
    }

    @Test
    void dataFromAnotherKeyStopsTheJob() {
        String foreign = new PiiCipher(new byte[32]).encrypt("PHONE", "+15550100101");
        assertThrows(IllegalStateException.class, () -> customer("N", foreign, "a@b.co"));
    }
}
