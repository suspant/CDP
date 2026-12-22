package com.corebank.common;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class SilverTableTest {
    private static SilverRow map(SilverTable t, String json) {
        return t.toSilver(json, 10, false, "test");
    }

    @Test
    void batchAndCdcEncodingsGiveTheSameRow() {
        String batch = "{\"TXN_ID\":\"1\",\"ACCOUNT_ID\":\"2\",\"TXN_TYPE\":\"C\",\"AMOUNT\":\"10.50\",\"CURRENCY\":\"usd\","
                + "\"CHANNEL\":\"mobile\",\"TXN_TS\":\"2024-01-02 03:04:05.678\",\"STATUS\":\"posted\",\"UPDATED_AT\":\"2024-01-02 03:04:05.678\"}";
        String cdc = "{\"TXN_ID\":1,\"ACCOUNT_ID\":2,\"TXN_TYPE\":\"C\",\"AMOUNT\":\"10.50\",\"CURRENCY\":\"usd\","
                + "\"CHANNEL\":\"mobile\",\"TXN_TS\":1704164645678,\"STATUS\":\"posted\",\"UPDATED_AT\":1704164645678}";
        String[] a = map(SilverTable.TRANSACTIONS, batch).values;
        assertArrayEquals(a, map(SilverTable.TRANSACTIONS, cdc).values);
        assertArrayEquals(new String[] {"1", "2", "CREDIT", "10.50", "USD", "MOBILE", "2024-01-02 03:04:05.678",
            "POSTED", "2024-01-02 03:04:05.678"}, a);
    }

    @Test
    void datesBefore1970() {
        assertEquals("1969-07-20", Cleansing.date("-14256000000"));
        assertEquals("1969-07-20", Cleansing.date("1969-07-20"));
    }

    @Test
    void badRowsAreRejectedWithAReason() {
        String t = "{\"TXN_ID\":1,\"ACCOUNT_ID\":2,\"TXN_TYPE\":\"%s\",\"AMOUNT\":\"%s\",\"CURRENCY\":\"USD\",\"TXN_TS\":0,\"STATUS\":\"POSTED\"}";
        assertEquals("AMOUNT must be positive", map(SilverTable.TRANSACTIONS, t.formatted("C", "-5")).rejectReason);
        assertEquals("TXN_TYPE is not recognised", map(SilverTable.TRANSACTIONS, t.formatted("XX", "5")).rejectReason);
        assertEquals("FULL_NAME is missing", map(SilverTable.CUSTOMERS, "{\"CUSTOMER_ID\":1,\"FULL_NAME\":\"  \"}").rejectReason);
        assertFalse(map(SilverTable.CUSTOMERS, "not json").valid());
    }

    @Test
    void deleteNeedsOnlyTheKey() {
        SilverRow r = SilverTable.CUSTOMERS.toSilver("{\"CUSTOMER_ID\":7,\"FULL_NAME\":null}", 10, true, "test");
        assertTrue(r.valid());
        assertEquals("7", r.values[0]);
    }

    @Test
    void fieldRules() {
        assertEquals("Asha Sample", Cleansing.titleCase("  asha   SAMPLE "));
        assertEquals("+15550100101", Cleansing.phone("+1 555-010-0101", "1"));
        assertEquals("+15550100101", Cleansing.phone("5550100101", "1"));
        assertEquals("+445550100101", Cleansing.phone("0044 555 010 0101", "1"));
        assertEquals("+445550100101", Cleansing.phone("(+44) 555 010 0101", "1"));
        assertNull(Cleansing.phone("123", "1"));
        assertEquals("a@b.co", Cleansing.email(" A@B.co "));
        assertNull(Cleansing.email("not-an-email"));
        assertEquals("NID1001A", Cleansing.nationalId("nid-1001-a"));
        assertNull(Cleansing.nationalId("0000000"));
        assertNull(Cleansing.nationalId("N/A"));
    }
}
