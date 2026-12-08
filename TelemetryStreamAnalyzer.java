package ua.kpi.comsys.streams;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Аналітика телеметрії IoT-пристроїв на (потенційно нескінченних) потоках.
 *
 * <p>Усі методи використовують ледачі операції з коротким замиканням
 * ({@code findFirst}, {@code limit}, {@code dropWhile} та власний {@code Gatherer}),
 * тому не намагаються прочитати нескінченний потік повністю.
 */
public class TelemetryStreamAnalyzer {

    /** Перша метрика пристрою {@code targetDeviceId} зі значенням, строго більшим за {@code criticalThreshold}. */
    public Optional<SensorMetric> findFirstAnomaly(Stream<SensorMetric> stream,
                                                   String targetDeviceId,
                                                   double criticalThreshold) {
        Stream<SensorMetric> source = required(stream, "stream");
        String deviceId = requiredText(targetDeviceId, "targetDeviceId");
        requireNumber(criticalThreshold, "criticalThreshold");

        return source
                .filter(metric -> metric != null && deviceId.equals(metric.deviceId()))
                .filter(metric -> metric.value() > criticalThreshold)
                .findFirst();
    }

    /**
     * Пропускає стабільні метрики на початку потоку ({@code value <= normalThreshold})
     * і повертає не більше {@code maxCount} наступних подій.
     */
    public List<SensorMetric> streamActiveMetrics(Stream<SensorMetric> stream,
                                                  double normalThreshold,
                                                  int maxCount) {
        Stream<SensorMetric> source = required(stream, "stream");
        requireNumber(normalThreshold, "normalThreshold");
        if (maxCount < 0) {
            throw new IllegalArgumentException("maxCount cannot be negative");
        }
        if (maxCount == 0) {
            return List.of();
        }
        return source
                .dropWhile(metric -> metric == null || metric.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }

    /**
     * Ковзне середнє з вікном {@code windowSize} для метрик типу {@code metricType};
     * повертає перші {@code outputLimit} значень.
     */
    public List<Double> calculateMovingAverages(Stream<SensorMetric> stream,
                                                String metricType,
                                                int windowSize,
                                                int outputLimit) {
        Stream<SensorMetric> source = required(stream, "stream");
        String type = requiredText(metricType, "metricType");
        if (windowSize <= 0) {
            throw new IllegalArgumentException("windowSize must be greater than 0");
        }
        if (outputLimit <= 0) {
            throw new IllegalArgumentException("outputLimit must be greater than 0");
        }
        return source
                .gather(MovingAverageGatherer.of(type, windowSize, outputLimit))
                .toList();
    }

    private static <T> T required(T value, String name) {
        return Optional.ofNullable(value)
                .orElseThrow(() -> new IllegalArgumentException(name + " cannot be null"));
    }

    private static String requiredText(String value, String name) {
        return Optional.ofNullable(value)
                .filter(text -> !text.isBlank())
                .orElseThrow(() -> new IllegalArgumentException(name + " cannot be null or blank"));
    }

    private static void requireNumber(double value, String name) {
        if (Double.isNaN(value)) {
            throw new IllegalArgumentException(name + " cannot be NaN");
        }
    }
}
