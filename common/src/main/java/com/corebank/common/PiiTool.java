package com.corebank.common;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/**
 * For authorised staff. Reads one value per line from standard input, so values stay out of the process list.
 *
 *   decrypt NATIONAL_ID|PHONE|EMAIL|MESSAGE   stored value -> plain value
 *   hash    NATIONAL_ID|PHONE|EMAIL           plain value  -> value to look up in a *_hash column
 */
public final class PiiTool {
    private PiiTool() {}

    public static void main(String[] args) throws IOException {
        if (args.length != 2 || !(args[0].equals("decrypt") || args[0].equals("hash"))) {
            System.err.println("Usage: PiiTool decrypt NATIONAL_ID|PHONE|EMAIL|MESSAGE, or PiiTool hash NATIONAL_ID|PHONE|EMAIL");
            System.exit(2);
        }
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        for (String line; (line = in.readLine()) != null; ) System.out.println(convert(args[0], args[1], line.trim()));
    }

    static String convert(String command, String label, String value) {
        if (command.equals("decrypt")) return PiiCipher.fromEnv().decrypt(label, value);
        PiiField field = PiiField.valueOf(label);
        return PiiHash.fromEnv().hash(field, field.clean(value));
    }
}
