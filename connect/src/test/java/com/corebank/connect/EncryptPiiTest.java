package com.corebank.connect;

import static org.junit.jupiter.api.Assertions.*;

import com.corebank.common.PiiCipher;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

class EncryptPiiTest {
    private static SchemaBuilder row(Schema phone) {
        return SchemaBuilder.struct().optional().field("CUSTOMER_ID", Schema.STRING_SCHEMA)
                .field("NATIONAL_ID", Schema.OPTIONAL_STRING_SCHEMA).field("PHONE", phone)
                .field("EMAIL", Schema.OPTIONAL_STRING_SCHEMA).field("CITY", Schema.OPTIONAL_STRING_SCHEMA);
    }

    private static Struct apply(Struct before, Struct after, Schema row) {
        Schema envelope = SchemaBuilder.struct().field("before", row).field("after", row).field("op", Schema.STRING_SCHEMA).build();
        Struct value = new Struct(envelope).put("before", before).put("after", after).put("op", "u");
        try (EncryptPii t = new EncryptPii()) {
            t.configure(Map.of());
            Struct out = (Struct) t.apply(new SourceRecord(null, null, "corebank.CORE.CUSTOMERS", envelope, value)).value();
            out.validate();
            return out;
        }
    }

    @Test
    void encryptsBothImagesAndLeavesOtherColumns() {
        Schema s = row(Schema.OPTIONAL_STRING_SCHEMA).build();
        Struct out = apply(new Struct(s).put("CUSTOMER_ID", "1").put("NATIONAL_ID", "NID-1"),
                new Struct(s).put("CUSTOMER_ID", "1").put("NATIONAL_ID", "NID-2").put("PHONE", "555").put("CITY", "X"), s);
        assertFalse(out.toString().contains("NID-") || out.toString().contains("555"), out.toString());
        PiiCipher c = PiiCipher.fromEnv();
        assertEquals("NID-1", c.decrypt("NATIONAL_ID", out.getStruct("before").getString("NATIONAL_ID")));
        assertEquals("NID-2", c.decrypt("NATIONAL_ID", out.getStruct("after").getString("NATIONAL_ID")));
        assertNull(out.getStruct("after").getString("EMAIL"));
        assertEquals("X", out.getStruct("after").getString("CITY"));
    }

    @Test
    void insertsHeartbeatsAndTablesWithoutPersonalDataPass() {
        Schema s = row(Schema.OPTIONAL_STRING_SCHEMA).build();
        assertNull(apply(null, new Struct(s).put("CUSTOMER_ID", "1"), s).getStruct("before"));
        Schema beat = SchemaBuilder.struct().field("ts_ms", Schema.INT64_SCHEMA).build();
        SourceRecord r = new SourceRecord(null, null, "heartbeat", beat, new Struct(beat).put("ts_ms", 1L));
        try (EncryptPii t = new EncryptPii()) {
            assertSame(r, t.apply(r));
            assertNull(t.apply(new SourceRecord(null, null, "t", null, null)).value());
        }
    }

    @Test
    void aNumericColumnStopsTheConnectorInsteadOfLeaking() {
        Schema s = row(Schema.OPTIONAL_INT64_SCHEMA).build();
        assertThrows(DataException.class, () -> apply(null, new Struct(s).put("CUSTOMER_ID", "1").put("PHONE", 5L), s));
    }
}
