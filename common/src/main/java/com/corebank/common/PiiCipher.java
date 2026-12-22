package com.corebank.common;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * AES-256-GCM for stored values. The result is text: "enc:v1:" and base64 of nonce, ciphertext and tag.
 *
 * The nonce is derived from the value with a keyed hash instead of being random, so the same value always gives the
 * same text. Batch and stream therefore write identical rows and a replay changes nothing. The cost is that equal
 * values can be recognised as equal without the key.
 *
 * The label (normally the column name) is authenticated: a value copied into another column does not decrypt.
 */
public final class PiiCipher {
    public static final String PREFIX = "enc:v1:";
    /** Label for a whole message that could not be read, so nobody knows what it contains. */
    public static final String MESSAGE = "MESSAGE";
    private static final int NONCE = 12;
    private static final int TAG_BITS = 128;

    private final SecretKeySpec encryptionKey;
    private final SecretKeySpec nonceKey;

    public PiiCipher(byte[] key) {
        encryptionKey = new SecretKeySpec(hmac(new SecretKeySpec(key, "HmacSHA256"), "encrypt"), "AES");
        nonceKey = new SecretKeySpec(hmac(new SecretKeySpec(key, "HmacSHA256"), "nonce"), "HmacSHA256");
    }

    private static final class Env {
        static final PiiCipher INSTANCE = new PiiCipher(PiiKeys.fromEnv(PiiKeys.ENCRYPTION));
    }

    public static PiiCipher fromEnv() {
        return Env.INSTANCE;
    }

    public String encrypt(String label, String value) {
        if (value == null) return null;
        byte[] nonce = Arrays.copyOf(hmac(nonceKey, label + "\0" + value), NONCE);
        byte[] sealed = run(Cipher.ENCRYPT_MODE, label, nonce, value.getBytes(StandardCharsets.UTF_8), 0);
        byte[] out = Arrays.copyOf(nonce, NONCE + sealed.length);
        System.arraycopy(sealed, 0, out, NONCE, sealed.length);
        return PREFIX + Base64.getEncoder().encodeToString(out);
    }

    /** Throws IllegalStateException for plain text, a wrong key or a changed value. None of these is a data quality problem. */
    public String decrypt(String label, String stored) {
        if (stored == null) return null;
        if (!stored.startsWith(PREFIX)) throw new IllegalStateException(label + " is stored without encryption");
        byte[] in;
        try {
            in = Base64.getDecoder().decode(stored.substring(PREFIX.length()));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(label + " is not a valid encrypted value");
        }
        if (in.length < NONCE + TAG_BITS / 8) throw new IllegalStateException(label + " is not a valid encrypted value");
        return new String(run(Cipher.DECRYPT_MODE, label, Arrays.copyOf(in, NONCE), in, NONCE), StandardCharsets.UTF_8);
    }

    /** For input that should already be encrypted: encrypts it if it is not, and fails if it was encrypted with another key. */
    public String ensureEncrypted(String label, String value) {
        if (value == null || !value.startsWith(PREFIX)) return encrypt(label, value);
        decrypt(label, value);
        return value;
    }

    private byte[] run(int mode, String label, byte[] nonce, byte[] in, int offset) {
        try {
            Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
            c.init(mode, encryptionKey, new GCMParameterSpec(TAG_BITS, nonce));
            c.updateAAD(label.getBytes(StandardCharsets.UTF_8));
            return c.doFinal(in, offset, in.length - offset);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot " + (mode == Cipher.ENCRYPT_MODE ? "encrypt " : "decrypt ") + label
                    + ". Is " + PiiKeys.ENCRYPTION + " the key the data was written with?", e);
        }
    }

    static byte[] hmac(SecretKeySpec key, String text) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            return mac.doFinal(text.getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
