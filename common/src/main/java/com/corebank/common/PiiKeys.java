package com.corebank.common;

import java.util.Arrays;
import java.util.Base64;

/** Reads keys from the environment only. A missing or weak key stops the job: it must never fall back to plain text. */
final class PiiKeys {
    static final String ENCRYPTION = "PII_ENCRYPTION_KEY";
    static final String HASH = "PII_HASH_KEY";

    private PiiKeys() {}

    static byte[] fromEnv(String name) {
        return parse(name, System.getenv(name));
    }

    /** Messages name the variable but never repeat its value. */
    static byte[] parse(String name, String base64) {
        if (base64 == null || base64.isBlank()) throw new IllegalStateException("Environment variable " + name + " is not set");
        byte[] key;
        try {
            key = Base64.getDecoder().decode(base64.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(name + " is not valid base64");
        }
        if (key.length != 32) throw new IllegalStateException(name + " must be 32 bytes, base64 encoded");
        return key;
    }

    static void requireDifferent(byte[] encryption, byte[] hash) {
        if (Arrays.equals(encryption, hash)) throw new IllegalStateException(ENCRYPTION + " and " + HASH + " must be different keys");
    }
}
