package com.kafka.sidecar.server.metrics

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * Simple metrics registry for Prometheus-style metrics
 * Replaces Micrometer with native Java/Kotlin implementation
 */
class SimpleMetricsRegistry {
    private val counters = ConcurrentHashMap<String, AtomicLong>()
    private val gauges = ConcurrentHashMap<String, () -> Double>()

    /**
     * Increment a counter metric
     */
    fun incrementCounter(name: String, tags: Map<String, String> = emptyMap()) {
        val key = buildMetricKey(name, tags)
        counters.computeIfAbsent(key) { AtomicLong(0) }.incrementAndGet()
    }

    /**
     * Get counter value
     */
    fun getCounter(name: String, tags: Map<String, String> = emptyMap()): Long {
        val key = buildMetricKey(name, tags)
        return counters[key]?.get() ?: 0L
    }

    /**
     * Register a gauge (function that returns current value)
     */
    fun registerGauge(name: String, tags: Map<String, String> = emptyMap(), valueFunction: () -> Double) {
        val key = buildMetricKey(name, tags)
        gauges[key] = valueFunction
    }

    /**
     * Export metrics in Prometheus text format
     */
    fun scrape(): String {
        val builder = StringBuilder()

        // Export counters
        val countersByMetric = counters.entries.groupBy { extractMetricName(it.key) }
        for ((metricName, entries) in countersByMetric) {
            builder.append("# HELP $metricName Total count\n")
            builder.append("# TYPE $metricName counter\n")
            for (entry in entries) {
                val tags = extractTags(entry.key)
                val tagString = if (tags.isEmpty()) "" else tags.entries.joinToString(",", "{", "}") { "${it.key}=\"${it.value}\"" }
                builder.append("$metricName$tagString ${entry.value.get()}\n")
            }
        }

        // Export gauges
        val gaugesByMetric = gauges.entries.groupBy { extractMetricName(it.key) }
        for ((metricName, entries) in gaugesByMetric) {
            builder.append("# HELP $metricName Current value\n")
            builder.append("# TYPE $metricName gauge\n")
            for (entry in entries) {
                val tags = extractTags(entry.key)
                val tagString = if (tags.isEmpty()) "" else tags.entries.joinToString(",", "{", "}") { "${it.key}=\"${it.value}\"" }
                builder.append("$metricName$tagString ${entry.value()}\n")
            }
        }

        return builder.toString()
    }

    /**
     * Build metric key with tags for internal storage
     * Format: metricName|tag1=value1|tag2=value2
     */
    private fun buildMetricKey(name: String, tags: Map<String, String>): String {
        if (tags.isEmpty()) return name
        val sortedTags = tags.entries.sortedBy { it.key }.joinToString("|") { "${it.key}=${it.value}" }
        return "$name|$sortedTags"
    }

    /**
     * Extract metric name from key
     */
    private fun extractMetricName(key: String): String {
        return key.substringBefore("|")
    }

    /**
     * Extract tags from key
     */
    private fun extractTags(key: String): Map<String, String> {
        if (!key.contains("|")) return emptyMap()

        return key.substringAfter("|")
            .split("|")
            .associate {
                val parts = it.split("=")
                parts[0] to parts.getOrElse(1) { "" }
            }
    }
}
