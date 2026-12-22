package com.corebank.streaming;

/** One Debezium change event with its Kafka coordinates, which identify it uniquely in bronze. */
public class CdcEvent {
    public String topic;
    public int partition;
    public long offset;
    public String table;
    /** r snapshot, c insert, u update, d delete, ? unreadable */
    public String op;
    /** Oracle commit SCN (snapshot SCN for op r). */
    public long scn;
    /** Time of the change in Oracle, epoch milliseconds. */
    public long tsMs;
    /** The changed row: "after", or "before" for a delete. */
    public String row;
    /** The whole message. As in row, personal columns are encrypted. */
    public String envelope;

    /** corebank.CORE.CUSTOMERS -> CUSTOMERS */
    static String tableOf(String topic) {
        return topic.substring(topic.lastIndexOf('.') + 1).toUpperCase(java.util.Locale.ROOT);
    }
}
