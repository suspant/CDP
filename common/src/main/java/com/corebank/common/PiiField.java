package com.corebank.common;

/** The source columns that are encrypted before they are stored, and the masked form that reports may show. */
public enum PiiField {
    NATIONAL_ID, PHONE, EMAIL;

    private static final String COUNTRY_CODE = System.getenv().getOrDefault("DEFAULT_COUNTRY_CODE", "1");

    public static boolean isPii(String column) {
        for (PiiField f : values()) if (f.name().equals(column)) return true;
        return false;
    }

    /** Must run before hashing, so that one value written in two ways gives one hash. */
    public String clean(String value) {
        return switch (this) {
            case NATIONAL_ID -> Cleansing.nationalId(value);
            case PHONE -> Cleansing.phone(value, COUNTRY_CODE);
            case EMAIL -> Cleansing.email(value);
        };
    }

    /**
     * Expects a cleaned value. Shows at most the last four characters and never more than a third of the value;
     * for an email, the first letter and the domain.
     */
    public String mask(String clean) {
        if (clean == null) return null;
        if (this == EMAIL) return clean.substring(0, clean.offsetByCodePoints(0, 1)) + "***" + clean.substring(clean.lastIndexOf('@'));
        int length = clean.codePointCount(0, clean.length());
        return "****" + clean.substring(clean.offsetByCodePoints(0, length - Math.min(4, length / 3)));
    }
}
