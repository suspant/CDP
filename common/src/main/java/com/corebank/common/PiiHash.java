package com.corebank.common;

import java.util.HexFormat;
import javax.crypto.spec.SecretKeySpec;

/**
 * HMAC-SHA256 of a cleaned value, so customers can be matched without decrypting anything. It needs a key because
 * national IDs and phone numbers are few enough to guess: anyone could hash them all and compare.
 */
public final class PiiHash {
    private final SecretKeySpec key;

    public PiiHash(byte[] key) {
        this.key = new SecretKeySpec(key, "HmacSHA256");
    }

    private static final class Env {
        static final PiiHash INSTANCE = load();

        private static PiiHash load() {
            byte[] hash = PiiKeys.fromEnv(PiiKeys.HASH);
            PiiKeys.requireDifferent(PiiKeys.fromEnv(PiiKeys.ENCRYPTION), hash);
            return new PiiHash(hash);
        }
    }

    public static PiiHash fromEnv() {
        return Env.INSTANCE;
    }

    public String hash(PiiField field, String clean) {
        return clean == null ? null : HexFormat.of().formatHex(PiiCipher.hmac(key, field + "\0" + clean));
    }
}
