package com.corebank.streaming;

import com.corebank.common.PiiCipher;
import com.corebank.common.PiiField;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Debezium already encrypts personal columns before they reach Kafka (see EncryptPii in the connect module). They are
 * checked here and encrypted if they are not, so nothing after this class ever holds them in plain text.
 */
public class CdcEventDeserializer implements KafkaRecordDeserializationSchema<CdcEvent> {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> rec, Collector<CdcEvent> out) {
        if (rec.value() == null) return; // tombstone
        CdcEvent e = new CdcEvent();
        e.topic = rec.topic();
        e.partition = rec.partition();
        e.offset = rec.offset();
        e.table = rec.topic().substring(rec.topic().lastIndexOf('.') + 1).toUpperCase(Locale.ROOT);
        String text = new String(rec.value(), StandardCharsets.UTF_8);
        try {
            JsonNode n = JSON.readTree(text);
            JsonNode source = n.path("source");
            String scn = source.path("commit_scn").asText("");
            if (scn.isEmpty() || scn.equals("null")) scn = source.path("scn").asText();
            String op = n.path("op").asText("");
            JsonNode row = n.path(op.equals("d") ? "before" : "after");
            if (!"rcud".contains(op) || op.length() != 1 || !row.isObject()) {
                throw new IllegalArgumentException("not a row change");
            }
            e.scn = Long.parseLong(scn);
            e.op = op;
            e.tsMs = source.path("ts_ms").asLong(rec.timestamp());
            boolean pii = encryptPii(n.path("before")) | encryptPii(n.path("after"));
            e.row = row.toString();
            e.envelope = pii ? n.toString() : text;
        } catch (IllegalStateException wrongKey) {
            throw wrongKey; // every customer would be affected: stop the job instead of rejecting them all
        } catch (Exception bad) {
            // Keep it in bronze and reject it later. Throwing here would stop the job on one bad message.
            // Nobody knows what an unreadable message contains, so all of it is encrypted.
            e.op = "?";
            e.scn = 0;
            e.tsMs = rec.timestamp();
            e.envelope = JsonNodeFactory.instance.textNode(PiiCipher.fromEnv().encrypt(PiiCipher.MESSAGE, text)).toString();
            e.row = e.envelope;
        }
        out.collect(e);
    }

    /** Returns whether the row has personal columns. */
    private static boolean encryptPii(JsonNode row) {
        boolean found = false;
        for (PiiField f : PiiField.values()) {
            JsonNode v = row.get(f.name());
            if (v == null || v.isNull()) continue;
            String plain = v.isValueNode() ? v.asText() : v.toString();
            ((ObjectNode) row).put(f.name(), PiiCipher.fromEnv().ensureEncrypted(f.name(), plain));
            found = true;
        }
        return found;
    }

    @Override
    public TypeInformation<CdcEvent> getProducedType() {
        return TypeInformation.of(CdcEvent.class);
    }
}
