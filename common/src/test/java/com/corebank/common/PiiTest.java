package com.corebank.common;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.Base64;
import org.junit.jupiter.api.Test;

class PiiTest {
    private static byte[] key(int b) {
        byte[] k = new byte[32];
        Arrays.fill(k, (byte) b);
        return k;
    }

    private final PiiCipher cipher = new PiiCipher(key(1));

    @Test
    void encryptionRoundTripsAndIsRepeatable() {
        for (String v : new String[] {"", "NID-1001-A", "Zoë 山田 🙂", "x".repeat(500)}) {
            String stored = cipher.encrypt("EMAIL", v);
            assertTrue(stored.startsWith("enc:v1:"));
            assertEquals(v, cipher.decrypt("EMAIL", stored));
            assertEquals(stored, new PiiCipher(key(1)).encrypt("EMAIL", v), "batch and stream must write the same text");
        }
        assertNull(cipher.encrypt("EMAIL", null));
        assertNull(cipher.decrypt("EMAIL", null));
    }

    @Test
    void wrongKeyColumnOrContentFails() {
        String stored = cipher.encrypt("PHONE", "+15550100101");
        assertThrows(IllegalStateException.class, () -> new PiiCipher(key(2)).decrypt("PHONE", stored));
        assertThrows(IllegalStateException.class, () -> new PiiCipher(key(2)).ensureEncrypted("PHONE", stored));
        assertThrows(IllegalStateException.class, () -> cipher.decrypt("EMAIL", stored));
        assertThrows(IllegalStateException.class, () -> cipher.decrypt("PHONE", "+15550100101"));
        assertThrows(IllegalStateException.class, () -> cipher.decrypt("PHONE", "enc:v1:AAAA"));
        byte[] raw = Base64.getDecoder().decode(stored.substring(7));
        raw[14] ^= 1;
        assertThrows(IllegalStateException.class, () -> cipher.decrypt("PHONE", "enc:v1:" + Base64.getEncoder().encodeToString(raw)));
        assertEquals(stored, cipher.ensureEncrypted("PHONE", stored));
        assertEquals(stored, cipher.ensureEncrypted("PHONE", "+15550100101"));
    }

    @Test
    void hashDependsOnKeyAndField() {
        String h = new PiiHash(key(3)).hash(PiiField.PHONE, "+15550100101");
        assertEquals(64, h.length());
        assertEquals(h, new PiiHash(key(3)).hash(PiiField.PHONE, "+15550100101"));
        assertNotEquals(h, new PiiHash(key(4)).hash(PiiField.PHONE, "+15550100101"));
        assertNotEquals(h, new PiiHash(key(3)).hash(PiiField.NATIONAL_ID, "+15550100101"));
        assertNull(new PiiHash(key(3)).hash(PiiField.PHONE, null));
    }

    @Test
    void masksShowLittle() {
        assertEquals("****001A", PiiField.NATIONAL_ID.mask("NID12345001A"));
        assertEquals("****1A", PiiField.NATIONAL_ID.mask("NID1001A"));
        assertEquals("****4", PiiField.NATIONAL_ID.mask("1234"));
        assertEquals("****0101", PiiField.PHONE.mask("+15550100101"));
        assertEquals("a***@example.com", PiiField.EMAIL.mask("asha@example.com"));
        assertNull(PiiField.EMAIL.mask(null));
    }

    @Test
    void badKeysAreRefusedWithoutShowingThem() {
        for (String bad : new String[] {null, " ", "c2hvcnQ=", "not*base64"}) {
            String m = assertThrows(IllegalStateException.class, () -> PiiKeys.parse("PII_HASH_KEY", bad)).getMessage();
            assertTrue(m.contains("PII_HASH_KEY"));
            assertFalse(bad != null && !bad.isBlank() && m.contains(bad));
        }
        assertThrows(IllegalStateException.class, () -> PiiKeys.requireDifferent(key(1), key(1)));
    }

    @Test
    void customersAreProtectedInSilverAndInRejections() {
        PiiCipher c = PiiCipher.fromEnv();
        String json = "{\"CUSTOMER_ID\":1,\"FULL_NAME\":\"%s\",\"NATIONAL_ID\":\"" + c.encrypt("NATIONAL_ID", "nid-1001-a")
                + "\",\"PHONE\":\"" + c.encrypt("PHONE", "123") + "\",\"EMAIL\":\"" + c.encrypt("EMAIL", " Asha@Example.com") + "\"}";
        SilverRow r = SilverTable.CUSTOMERS.toSilver(json.formatted("Asha"), 1, false, "test");
        assertTrue(r.valid());
        assertEquals("NID1001A", c.decrypt("NATIONAL_ID", value(r, "national_id")));
        assertEquals("asha@example.com", c.decrypt("EMAIL", value(r, "email")));
        assertEquals(PiiTool.convert("hash", "NATIONAL_ID", "NID 1001 A"), value(r, "national_id_hash"));
        assertEquals("a***@example.com", value(r, "email_masked"));
        for (String column : new String[] {"phone", "phone_hash", "phone_masked"}) assertNull(value(r, column), "unusable phone");

        SilverRow rejected = SilverTable.CUSTOMERS.toSilver(json.formatted(" "), 1, false, "test");
        assertFalse(rejected.valid());
        assertFalse(rejected.payload.contains("1001"));
    }

    @Test
    void plainInputStopsTheJobInsteadOfBeingStored() {
        assertThrows(IllegalStateException.class, () -> SilverTable.CUSTOMERS.toSilver(
                "{\"CUSTOMER_ID\":1,\"FULL_NAME\":\"A\",\"PHONE\":\"5550100101\"}", 1, false, "test"));
    }

    private static String value(SilverRow r, String column) {
        return r.values[SilverTable.CUSTOMERS.columns.indexOf(column)];
    }
}
