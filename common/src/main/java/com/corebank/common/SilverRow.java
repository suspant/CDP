package com.corebank.common;

import java.io.Serializable;

/** One source row after cleaning: either a valid silver row or a rejection. Public fields so Flink treats it as a POJO. */
public class SilverRow implements Serializable {
    public String table;
    public String pk;
    /** Values in the order of {@link SilverTable#columns}; column 0 is the key. */
    public String[] values;
    public long scn;
    public boolean deleted;
    public String loadedBy;
    /** Null when the row is valid. */
    public String rejectReason;
    public String payload;

    public boolean valid() {
        return rejectReason == null;
    }
}
