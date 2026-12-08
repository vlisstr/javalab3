package ua.kpi.comsys.streams;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(2)
class TelemetryStreamAnalyzerTest {

    private static final double EPS = 1e-9;
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private final TelemetryStreamAnalyzer analyzer = new TelemetryStreamAnalyzer();

    private static SensorMetric metric(String device, String type, double value, int second) {
        return new SensorMetric(device, type, value, T0.plusSeconds(second));
    }

    /** Нескінченний потік: 0, 1, 2, ... — значення дорівнює номеру події. */
    private static Stream<SensorMetric> counting(String device, String type) {
        return Stream.iterate(0, i -> i + 1).map(i -> metric(device, type, i, i));
    }

    /** Нескінченний потік, що повторює задану послідовність по колу. */
    private static Stream<SensorMetric> cycle(List<SensorMetric> pattern) {
        AtomicInteger index = new AtomicInteger();
        return Stream.generate(() -> pattern.get(index.getAndIncrement() % pattern.size()));
    }

    @Nested
    @DisplayName("findFirstAnomaly()")
    class FindFirstAnomaly {

        @Test
        void findsFirstAnomalyInInfiniteStream() {
            Optional<SensorMetric> anomaly = analyzer.findFirstAnomaly(counting("dev-1", "temp"), "dev-1", 41.5);
            assertEquals(Optional.of(42.0), anomaly.map(SensorMetric::value));
        }

        @Test
        void filtersByDevice() {
            Stream<SensorMetric> infinite = cycle(List.of(
                    metric("dev-A", "temp", 100, 0),
                    metric("dev-B", "temp", 20, 1),
                    metric("dev-B", "temp", 99, 2)));
            Optional<SensorMetric> anomaly = analyzer.findFirstAnomaly(infinite, "dev-B", 50);
            assertEquals(Optional.of("dev-B"), anomaly.map(SensorMetric::deviceId));
            assertEquals(Optional.of(99.0), anomaly.map(SensorMetric::value));
        }

        @Test
        void thresholdIsStrict() {
            Stream<SensorMetric> finite = Stream.of(metric("d", "t", 50, 0), metric("d", "t", 50.1, 1));
            assertEquals(Optional.of(50.1),
                    analyzer.findFirstAnomaly(finite, "d", 50).map(SensorMetric::value));
        }

        @Test
        void emptyWhenNothingFoundInFiniteStream() {
            Stream<SensorMetric> finite = Stream.of(metric("d", "t", 10, 0), metric("other", "t", 999, 1));
            assertTrue(analyzer.findFirstAnomaly(finite, "d", 50).isEmpty());
        }

        @Test
        void emptyForEmptyStream() {
            assertTrue(analyzer.findFirstAnomaly(Stream.empty(), "d", 0).isEmpty());
        }

        @Test
        void consumesOnlyUntilFirstMatch() {
            AtomicInteger pulled = new AtomicInteger();
            analyzer.findFirstAnomaly(counting("d", "t").peek(m -> pulled.incrementAndGet()), "d", 4.5);
            assertEquals(6, pulled.get()); // значення 0..5, далі потік не читається
        }

        @Test
        void nullStreamThrows() {
            assertThrows(IllegalArgumentException.class, () -> analyzer.findFirstAnomaly(null, "d", 1));
        }

        @ParameterizedTest
        @NullAndEmptySource
        @ValueSource(strings = {"   "})
        void invalidDeviceThrows(String device) {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.findFirstAnomaly(Stream.empty(), device, 1));
        }

        @Test
        void nanThresholdThrows() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.findFirstAnomaly(Stream.empty(), "d", Double.NaN));
        }
    }

    @Nested
    @DisplayName("streamActiveMetrics()")
    class StreamActiveMetrics {

        @Test
        void skipsStablePrefixThenTakesMaxCountFromInfiniteStream() {
            List<SensorMetric> result = analyzer.streamActiveMetrics(counting("d", "t"), 9.5, 3);
            assertEquals(List.of(10.0, 11.0, 12.0), result.stream().map(SensorMetric::value).toList());
        }

        @Test
        void valueEqualToThresholdIsStable() {
            Stream<SensorMetric> s = Stream.of(metric("d", "t", 5, 0), metric("d", "t", 5, 1), metric("d", "t", 6, 2));
            List<SensorMetric> result = analyzer.streamActiveMetrics(s, 5, 10);
            assertEquals(List.of(6.0), result.stream().map(SensorMetric::value).toList());
        }

        @Test
        void onlyLeadingStableMetricsAreDropped() {
            Stream<SensorMetric> infinite = cycle(List.of(
                    metric("d", "t", 1, 0),
                    metric("d", "t", 80, 1),
                    metric("d", "t", 2, 2)));
            List<SensorMetric> result = analyzer.streamActiveMetrics(infinite, 10, 4);
            assertEquals(List.of(80.0, 2.0, 1.0, 80.0), result.stream().map(SensorMetric::value).toList());
        }

        @Test
        void finiteStreamShorterThanMaxCount() {
            Stream<SensorMetric> s = Stream.of(metric("d", "t", 0, 0), metric("d", "t", 7, 1), metric("d", "t", 8, 2));
            assertEquals(2, analyzer.streamActiveMetrics(s, 1, 100).size());
        }

        @Test
        void allStableFiniteStreamGivesEmptyList() {
            Stream<SensorMetric> s = Stream.of(metric("d", "t", 0, 0), metric("d", "t", 1, 1));
            assertTrue(analyzer.streamActiveMetrics(s, 1, 5).isEmpty());
        }

        @Test
        void zeroMaxCountReturnsImmediatelyEvenForInfiniteStableStream() {
            Stream<SensorMetric> alwaysStable = Stream.generate(() -> metric("d", "t", 0, 0));
            assertTrue(analyzer.streamActiveMetrics(alwaysStable, 10, 0).isEmpty());
        }

        @Test
        void nullStreamThrows() {
            assertThrows(IllegalArgumentException.class, () -> analyzer.streamActiveMetrics(null, 1, 1));
        }

        @Test
        void negativeMaxCountThrows() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.streamActiveMetrics(Stream.empty(), 1, -1));
        }

        @Test
        void nanThresholdThrows() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.streamActiveMetrics(Stream.empty(), Double.NaN, 1));
        }
    }

    @Nested
    @DisplayName("calculateMovingAverages() — кастомний Gatherer")
    class MovingAverages {

        @Test
        void movingAverageOverInfiniteStream() {
            // значення 0,1,2,3,4,5 ; вікно 3
            List<Double> result = analyzer.calculateMovingAverages(counting("d", "temp"), "temp", 3, 6);
            List<Double> expected = List.of(0.0, 0.5, 1.0, 2.0, 3.0, 4.0);
            assertEquals(expected.size(), result.size());
            for (int i = 0; i < expected.size(); i++) {
                assertEquals(expected.get(i), result.get(i), EPS);
            }
        }

        @Test
        void usesOnlyRequestedMetricType() {
            Stream<SensorMetric> infinite = cycle(List.of(
                    metric("d", "temp", 10, 0),
                    metric("d", "humidity", 1000, 1),
                    metric("d", "temp", 20, 2)));
            // temp: 10, 20, 10, 20 ; вікно 2
            List<Double> result = analyzer.calculateMovingAverages(infinite, "temp", 2, 4);
            assertEquals(List.of(10.0, 15.0, 15.0, 15.0), result);
        }

        @Test
        void windowOfOneReturnsValuesThemselves() {
            List<Double> result = analyzer.calculateMovingAverages(counting("d", "t"), "t", 1, 4);
            assertEquals(List.of(0.0, 1.0, 2.0, 3.0), result);
        }

        @Test
        void stopsReadingSourceAfterOutputLimit() {
            AtomicInteger pulled = new AtomicInteger();
            Stream<SensorMetric> source = counting("d", "t").peek(m -> pulled.incrementAndGet());
            assertEquals(5, analyzer.calculateMovingAverages(source, "t", 3, 5).size());
            assertEquals(5, pulled.get());
        }

        @Test
        void finiteStreamShorterThanLimit() {
            Stream<SensorMetric> s = Stream.of(metric("d", "t", 2, 0), metric("d", "t", 4, 1));
            assertEquals(List.of(2.0, 3.0), analyzer.calculateMovingAverages(s, "t", 5, 100));
        }

        @Test
        void eachCallHasIndependentState() {
            List<Double> first = analyzer.calculateMovingAverages(counting("d", "t"), "t", 2, 3);
            List<Double> second = analyzer.calculateMovingAverages(counting("d", "t"), "t", 2, 3);
            assertEquals(first, second);
        }

        @Test
        void nullStreamThrows() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(null, "t", 1, 1));
        }

        @ParameterizedTest
        @NullAndEmptySource
        @ValueSource(strings = {"   "})
        void invalidMetricTypeThrows(String type) {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(Stream.empty(), type, 1, 1));
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1})
        void nonPositiveWindowThrows(int window) {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(Stream.empty(), "t", window, 1));
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1})
        void nonPositiveLimitThrows(int limit) {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(Stream.empty(), "t", 1, limit));
        }
    }
}
