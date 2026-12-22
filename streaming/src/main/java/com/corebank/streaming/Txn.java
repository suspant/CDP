package com.corebank.streaming;

import java.math.BigDecimal;

/** A valid, newly inserted transaction. */
public class Txn {
    public long txnId;
    public long accountId;
    public BigDecimal amount;
    public String currency;
    public String channel;
    public long tsMs;
}
