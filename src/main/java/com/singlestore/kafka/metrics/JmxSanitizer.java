package com.singlestore.kafka.metrics;

import java.util.regex.Pattern;
import javax.management.ObjectName;

final class JmxSanitizer {
    private static final Pattern MBEAN_PATTERN = Pattern.compile("[\\w-%\\. \\t]*");

    private JmxSanitizer() {
    }

    static String jmxSanitize(String value) {
        if (MBEAN_PATTERN.matcher(value).matches()) {
            return value;
        }
        return ObjectName.quote(value);
    }
}
