package com.corebank.common;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.regex.Pattern;

/** Field-level cleaning rules. Every method returns null when there is no usable value. */
public final class Cleansing {
    private static final Pattern EMAIL = Pattern.compile("[^@\\s]+@[^@\\s]+\\.[^@\\s.]+");
    private static final Pattern EPOCH_MS = Pattern.compile("-?\\d+");
    private static final DateTimeFormatter OUT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS");

    private Cleansing() {}

    public static String text(String s) {
        if (s == null) return null;
        String t = s.trim().replaceAll("\\s+", " ");
        return t.isEmpty() ? null : t;
    }

    public static String upper(String s) {
        String t = text(s);
        return t == null ? null : t.toUpperCase(Locale.ROOT);
    }

    public static String titleCase(String s) {
        String t = text(s);
        if (t == null) return null;
        StringBuilder out = new StringBuilder(t.length());
        boolean start = true;
        for (char c : t.toLowerCase(Locale.ROOT).toCharArray()) {
            out.append(start ? Character.toTitleCase(c) : c);
            start = !Character.isLetterOrDigit(c) && c != '\'';
        }
        return out.toString();
    }

    public static String email(String s) {
        String t = text(s);
        return t != null && EMAIL.matcher(t).matches() ? t.toLowerCase(Locale.ROOT) : null;
    }

    /** International form. A number without "+" or "00" is assumed to be in the default country. */
    public static String phone(String s, String defaultCountryCode) {
        String t = text(s);
        if (t == null) return null;
        String digits = t.replaceAll("\\D", "");
        if (!t.startsWith("+") && !t.startsWith("(+")) {
            digits = digits.startsWith("00") ? digits.substring(2)
                    : defaultCountryCode + digits.replaceFirst("^0", "");
        }
        return digits.length() >= 8 && digits.length() <= 15 ? "+" + digits : null;
    }

    /** Letters and digits only. Placeholders such as "0000" or "N/A" would match strangers, so they are dropped. */
    public static String nationalId(String s) {
        String t = upper(s);
        if (t == null) return null;
        t = t.replaceAll("[^\\p{L}\\p{N}]", "");
        return t.length() < 4 || t.chars().distinct().count() == 1 ? null : t;
    }

    /** Accepts epoch milliseconds (Debezium) or "yyyy-MM-dd HH:mm:ss.SSS" (batch). Both are UTC. */
    public static String timestamp(String s) {
        LocalDateTime t = parse(s);
        return t == null ? null : OUT.format(t);
    }

    public static String date(String s) {
        LocalDateTime t = parse(s);
        return t == null ? null : t.toLocalDate().toString();
    }

    private static LocalDateTime parse(String s) {
        String t = text(s);
        if (t == null) return null;
        if (EPOCH_MS.matcher(t).matches()) {
            return LocalDateTime.ofInstant(Instant.ofEpochMilli(Long.parseLong(t)), ZoneOffset.UTC);
        }
        return t.length() == 10 ? LocalDate.parse(t).atStartOfDay() : LocalDateTime.parse(t.replace(' ', 'T'));
    }
}
