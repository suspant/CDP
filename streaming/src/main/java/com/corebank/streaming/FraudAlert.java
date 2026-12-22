package com.corebank.streaming;

import java.math.BigDecimal;

public class FraudAlert {
    public long txnId;
    public String rule;
    public long accountId;
    public BigDecimal amount;
    public String currency;
    public String detail;

    static FraudAlert of(Txn t, String rule, String detail) {
        FraudAlert a = new FraudAlert();
        a.txnId = t.txnId;
        a.rule = rule;
        a.accountId = t.accountId;
        a.amount = t.amount;
        a.currency = t.currency;
        a.detail = detail;
        return a;
    }
}
