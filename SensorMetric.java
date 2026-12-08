package ua.kpi.comsys.streams;

import java.time.Instant;

/**
 * Одне вимірювання з IoT-пристрою.
 *
 * @param deviceId   ідентифікатор пристрою
 * @param metricType тип метрики (наприклад, "temperature")
 * @param value      значення
 * @param timestamp  час вимірювання
 */
public record SensorMetric(String deviceId, String metricType, double value, Instant timestamp) {
}
