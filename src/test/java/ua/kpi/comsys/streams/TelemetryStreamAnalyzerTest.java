package ua.kpi.comsys.streams;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TelemetryStreamAnalyzerTest {
    private final TelemetryStreamAnalyzer analyzer = new TelemetryStreamAnalyzer();

    @Test
    void findsFirstAnomalyForTargetDevice() {
        var wrongDevice = metric("device-2", "temperature", 100);
        var atThreshold = metric("device-1", "temperature", 50);
        var firstAnomaly = metric("device-1", "temperature", 51);
        var laterAnomaly = metric("device-1", "temperature", 80);

        var result = analyzer.findFirstAnomaly(
                Stream.of(wrongDevice, atThreshold, firstAnomaly, laterAnomaly), "device-1", 50);

        assertEquals(firstAnomaly, result.orElseThrow());
    }

    @Test
    void returnsEmptyOptionalIfNoMatchingAnomalyExists() {
        var result = analyzer.findFirstAnomaly(
                Stream.of(metric("device-2", "temperature", 100),
                        metric("device-1", "temperature", 45)), "device-1", 50);

        assertTrue(result.isEmpty());
    }

    @Test
    void returnsEmptyOptionalForEmptyStream() {
        assertTrue(analyzer.findFirstAnomaly(Stream.empty(), "device-1", 50).isEmpty());
    }

    @Test
    @Timeout(2)
    void findsAnomalyAndStopsInfiniteStream() {
        var generated = new AtomicInteger();
        var stream = Stream.generate(() -> temperature(generated.getAndIncrement()));

        var result = analyzer.findFirstAnomaly(stream, "device-1", 5);

        assertEquals(temperature(6), result.orElseThrow());
        assertEquals(7, generated.get());
    }

    @Test
    void rejectsNullStreamInAnomalySearch() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(null, "device-1", 10));
    }

    @Test
    void rejectsNullTargetDevice() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstAnomaly(Stream.empty(), null, 10));
    }

    @Test
    void skipsOnlyInitialStableMetrics() {
        var result = analyzer.streamActiveMetrics(
                Stream.of(temperature(2), temperature(5), temperature(6),
                        temperature(1), temperature(9), temperature(10)), 5, 3);

        assertEquals(List.of(temperature(6), temperature(1), temperature(9)), result);
    }

    @Test
    void startsImmediatelyWhenFirstMetricIsActive() {
        var result = analyzer.streamActiveMetrics(
                Stream.of(temperature(8), temperature(1)), 5, 5);

        assertEquals(List.of(temperature(8), temperature(1)), result);
    }

    @Test
    void returnsEmptyListIfAllMetricsAreStable() {
        var result = analyzer.streamActiveMetrics(
                Stream.of(temperature(1), temperature(5), temperature(2)), 5, 3);

        assertTrue(result.isEmpty());
    }

    @Test
    void returnsEmptyActiveHistoryForEmptyStream() {
        assertTrue(analyzer.streamActiveMetrics(Stream.empty(), 5, 3).isEmpty());
    }

    @Test
    @Timeout(2)
    void limitsActiveMetricsFromInfiniteStream() {
        var generated = new AtomicInteger();
        var stream = Stream.iterate(0, n -> n + 1)
                .map(n -> {
                    generated.incrementAndGet();
                    return temperature(n);
                });

        var result = analyzer.streamActiveMetrics(stream, 2, 4);

        assertEquals(List.of(temperature(3), temperature(4), temperature(5), temperature(6)), result);
        assertEquals(7, generated.get());
    }

    @Test
    void rejectsNullStreamWhenTakingActiveMetrics() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.streamActiveMetrics(null, 5, 3));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
    void rejectsNonPositiveMaxCount(int maxCount) {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.streamActiveMetrics(Stream.empty(), 5, maxCount));
    }

    @Test
    void calculatesMovingAveragesForCompleteWindows() {
        var result = analyzer.calculateMovingAverages(
                Stream.of(temperature(10), temperature(20), temperature(30),
                        temperature(40), temperature(50)), "temperature", 3, 10);

        assertEquals(List.of(20.0, 30.0, 40.0), result);
    }

    @Test
    void filtersMetricTypeBeforeUpdatingWindow() {
        var humidity = metric("device-1", "humidity", 1000);
        var result = analyzer.calculateMovingAverages(
                Stream.of(temperature(4), humidity, temperature(8), humidity, temperature(12)),
                "temperature", 2, 10);

        assertEquals(List.of(6.0, 10.0), result);
    }

    @Test
    void includesMatchingMetricsFromDifferentDevices() {
        var result = analyzer.calculateMovingAverages(
                Stream.of(metric("device-1", "temperature", 2),
                        metric("device-2", "temperature", 6)), "temperature", 2, 5);

        assertEquals(List.of(4.0), result);
    }

    @Test
    void returnsNoAveragesForIncompleteWindow() {
        var result = analyzer.calculateMovingAverages(
                Stream.of(temperature(10), temperature(20)), "temperature", 3, 5);

        assertTrue(result.isEmpty());
    }

    @Test
    void returnsNoAveragesIfMetricTypeIsAbsent() {
        var result = analyzer.calculateMovingAverages(
                Stream.of(temperature(10), temperature(20)), "humidity", 2, 5);

        assertTrue(result.isEmpty());
    }

    @Test
    void returnsNoAveragesForEmptyStream() {
        assertTrue(analyzer.calculateMovingAverages(Stream.empty(), "temperature", 2, 5).isEmpty());
    }

    @Test
    void calculatesFractionalAndNegativeValues() {
        var result = analyzer.calculateMovingAverages(
                Stream.of(temperature(-4.5), temperature(2.5), temperature(6.5)),
                "temperature", 2, 5);

        assertEquals(List.of(-1.0, 4.5), result);
    }

    @Test
    void supportsWindowSizeOfOne() {
        var result = analyzer.calculateMovingAverages(
                Stream.of(temperature(3), temperature(5), temperature(7)), "temperature", 1, 2);

        assertEquals(List.of(3.0, 5.0), result);
    }

    @Test
    void stopsAfterRequestedNumberOfAverages() {
        var result = analyzer.calculateMovingAverages(
                Stream.of(temperature(1), temperature(2), temperature(3), temperature(4)),
                "temperature", 2, 1);

        assertEquals(List.of(1.5), result);
    }

    @Test
    @Timeout(2)
    void limitsMovingAveragesFromInfiniteStream() {
        var generated = new AtomicInteger();
        var stream = Stream.generate(() -> {
            int n = generated.getAndIncrement();
            String type = n % 2 == 0 ? "temperature" : "humidity";
            return metric("device-1", type, n);
        });

        var result = analyzer.calculateMovingAverages(stream, "temperature", 3, 4);

        assertEquals(List.of(2.0, 4.0, 6.0, 8.0), result);
        assertEquals(11, generated.get());
    }

    @Test
    void keepsIndependentWindowsForSeparateCalls() {
        var first = analyzer.calculateMovingAverages(
                Stream.of(temperature(2), temperature(4)), "temperature", 2, 1);
        var second = analyzer.calculateMovingAverages(
                Stream.of(temperature(10), temperature(20)), "temperature", 2, 1);

        assertEquals(List.of(3.0), first);
        assertEquals(List.of(15.0), second);
    }

    @Test
    @Timeout(2)
    void handlesParallelInfiniteStreamInEncounterOrder() {
        var stream = Stream.iterate(1, n -> n + 1).map(n -> temperature(n)).parallel();

        var result = analyzer.calculateMovingAverages(stream, "temperature", 2, 3);

        assertEquals(List.of(1.5, 2.5, 3.5), result);
    }

    @Test
    void rejectsNullStreamWhenCalculatingAverages() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(null, "temperature", 2, 5));
    }

    @Test
    void rejectsNullMetricType() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.empty(), null, 2, 5));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
    void rejectsNonPositiveWindowSize(int windowSize) {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.empty(), "temperature", windowSize, 5));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
    void rejectsNonPositiveOutputLimit(int outputLimit) {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.empty(), "temperature", 2, outputLimit));
    }

    private static SensorMetric temperature(double value) {
        return metric("device-1", "temperature", value);
    }

    private static SensorMetric metric(String deviceId, String metricType, double value) {
        return new SensorMetric(deviceId, metricType, value, Instant.EPOCH);
    }
}
