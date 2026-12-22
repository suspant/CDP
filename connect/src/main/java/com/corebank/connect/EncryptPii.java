package com.corebank.connect;

import com.corebank.common.PiiCipher;
import com.corebank.common.PiiField;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.Transformation;

/**
 * Encrypts personal columns inside the connector, before a change is sent to Kafka. The key comes from the
 * environment, not from the connector settings, because the Connect REST API shows those to anyone who can reach it.
 */
public class EncryptPii implements Transformation<SourceRecord> {
    @Override
    public void configure(Map<String, ?> configs) {
        PiiCipher.fromEnv(); // a missing key stops the connector before it reads anything
    }

    @Override
    public SourceRecord apply(SourceRecord record) {
        if (record.value() instanceof Struct envelope) {
            encrypt(envelope, "before");
            encrypt(envelope, "after");
        }
        return record;
    }

    private static void encrypt(Struct envelope, String part) {
        if (envelope.schema().field(part) == null || !(envelope.get(part) instanceof Struct row)) return;
        for (PiiField f : PiiField.values()) {
            Field column = row.schema().field(f.name());
            if (column == null) continue;
            if (column.schema().type() != Schema.Type.STRING) {
                throw new DataException(f + " is " + column.schema().type() + ", and only text columns can be encrypted");
            }
            row.put(column, PiiCipher.fromEnv().encrypt(f.name(), row.getString(f.name())));
        }
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public void close() {}
}
