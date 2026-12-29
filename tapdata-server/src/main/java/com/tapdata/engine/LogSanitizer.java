package com.tapdata.engine;

import java.util.regex.Pattern;

public final class LogSanitizer {
    private static final Pattern CREDENTIAL = Pattern.compile(
            "(?i)((?:password|passwd|pwd|secret|token|access[-_]?key|api[-_]?key|authorization)"+
            "[\"']?\\s*[:=]\\s*)(?:bearer\\s+|basic\\s+)?(?:\"[^\"\\n]*\"|'[^'\\n]*'|[^\\s,;&]+)");
    private static final Pattern USER_INFO = Pattern.compile("(://)[^/\\s@]+@");

    private LogSanitizer() {}

    public static String clean(String text) {
        String sanitized = CREDENTIAL.matcher(text.replace("\0", "")).replaceAll("$1***");
        return USER_INFO.matcher(sanitized).replaceAll("$1***@");
    }
}
