package com.singlestore.kafka.metrics;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.management.ObjectName;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class SingleStoreTaskMetricsTest {

    @Test
    public void sanitizesSimpleNamesWithoutQuoting() {
        assertEquals("connector-1", JmxSanitizer.jmxSanitize("connector-1"));
        assertEquals("task 0", JmxSanitizer.jmxSanitize("task 0"));
    }

    @Test
    public void quotesValuesWithSpecialCharacters() {
        assertEquals(ObjectName.quote("task=0"), JmxSanitizer.jmxSanitize("task=0"));
        assertEquals(ObjectName.quote("prod,1"), JmxSanitizer.jmxSanitize("prod,1"));
        assertEquals(ObjectName.quote("a\nb"), JmxSanitizer.jmxSanitize("a\nb"));
    }

    @Test
    public void createsSanitizedObjectName() throws Exception {
        Map<String, String> tags = new LinkedHashMap<>();
        tags.put("env", "prod,1");
        SingleStoreTaskMetrics metrics = new SingleStoreTaskMetrics("connector,1", "task=0", tags);
        Field field = SingleStoreTaskMetrics.class.getDeclaredField("objectName");
        field.setAccessible(true);
        ObjectName actual = (ObjectName) field.get(metrics);
        ObjectName expected = new ObjectName(
            "singlestore.kafka:type=connector-metrics,context=sink,connector-name="
                + ObjectName.quote("connector,1")
                + ",task=" + ObjectName.quote("task=0")
                + ",env=" + ObjectName.quote("prod,1")
        );
        assertEquals(expected, actual);
    }

    @Test
    public void usesDefaultsForNullNames() throws Exception {
        SingleStoreTaskMetrics metrics = new SingleStoreTaskMetrics(null, null, Collections.emptyMap());
        Field field = SingleStoreTaskMetrics.class.getDeclaredField("objectName");
        field.setAccessible(true);
        ObjectName actual = (ObjectName) field.get(metrics);
        ObjectName expected = new ObjectName(
            "singlestore.kafka:type=connector-metrics,context=sink,connector-name=unknown,task=unknown"
        );
        assertEquals(expected, actual);
    }
}
