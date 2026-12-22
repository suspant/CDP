package com.corebank.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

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
            e.row = row.toString();
            e.envelope = text;
        } catch (Exception bad) {
            // Keep it in bronze and reject it later. Throwing here would stop the job on one bad message.
            e.op = "?";
            e.scn = 0;
            e.tsMs = rec.timestamp();
            e.envelope = JsonNodeFactory.instance.textNode(text).toString();
            e.row = e.envelope;
        }
        out.collect(e);
    }

    @Override
    public TypeInformation<CdcEvent> getProducedType() {
        return TypeInformation.of(CdcEvent.class);
    }
}
