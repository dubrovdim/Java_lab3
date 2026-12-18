package ua.kpi.comsys.streams;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherer;
import java.util.stream.Stream;

public class TelemetryStreamAnalyzer {
    public Optional<SensorMetric> findFirstAnomaly(Stream<SensorMetric> stream,
                                                  String targetDeviceId, double criticalThreshold) {
        if (stream == null || targetDeviceId == null) {
            throw new IllegalArgumentException("Stream and targetDeviceId cannot be null");
        }

        return stream.sequential()
                .filter(metric -> targetDeviceId.equals(metric.deviceId()))
                .filter(metric -> metric.value() > criticalThreshold)
                .findFirst();
    }

    public List<SensorMetric> streamActiveMetrics(Stream<SensorMetric> stream,
                                                  double normalThreshold, int maxCount) {
        if (stream == null) {
            throw new IllegalArgumentException("Stream cannot be null");
        }
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than 0");
        }

        return stream.sequential()
                .dropWhile(metric -> metric.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }

    public List<Double> calculateMovingAverages(Stream<SensorMetric> stream,
                                                String metricType, int windowSize, int outputLimit) {
        if (stream == null || metricType == null) {
            throw new IllegalArgumentException("Stream and metricType cannot be null");
        }
        if (windowSize <= 0) {
            throw new IllegalArgumentException("windowSize must be greater than 0");
        }
        if (outputLimit <= 0) {
            throw new IllegalArgumentException("outputLimit must be greater than 0");
        }

        Gatherer<Double, Deque<Double>, Double> movingAverage = Gatherer.ofSequential(
                ArrayDeque::new,
                (window, value, downstream) -> {
                    if (window.size() == windowSize) {
                        window.removeFirst();
                    }
                    window.addLast(value);

                    if (window.size() < windowSize) {
                        return true;
                    }

                    double average = window.stream().mapToDouble(Double::doubleValue)
                            .average().orElseThrow();
                    return downstream.push(average);
                });

        return stream.sequential()
                .filter(metric -> metricType.equals(metric.metricType()))
                .map(SensorMetric::value)
                .gather(movingAverage)
                .limit(outputLimit)
                .toList();
    }
}
