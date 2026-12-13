package com.fastrpc.circuitbreaker;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.circuitbreaker.constant.Outcome;
import com.fastrpc.circuitbreaker.constant.Result;
import com.fastrpc.circuitbreaker.metrics.CountBasedMetrics;
import com.fastrpc.circuitbreaker.metrics.Metrics;
import com.fastrpc.circuitbreaker.metrics.Snapshot;
import com.fastrpc.circuitbreaker.metrics.TimeBasedMetrics;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

public class CircuitBreakerMetrics implements CircuitBreaker.Metrics {


    private final Metrics metrics;
    private final float failureRateThreshold;
    private final LongAdder numberOfNotPermittedCalls;
    private final int minimumNumberOfCalls;


    private CircuitBreakerMetrics(int windowSize,
                                  CircuitBreakerConfig.SlidingWindowType slidingWindowType,
                                  CircuitBreakerConfig circuitBreakerConfig) {
        if (slidingWindowType == CircuitBreakerConfig.SlidingWindowType.COUNT_BASED) {
            this.metrics = new CountBasedMetrics(windowSize);
            this.minimumNumberOfCalls = Math.min(circuitBreakerConfig.getSlidingWindowSize(), windowSize);
        } else {
            this.metrics = new TimeBasedMetrics(
                    circuitBreakerConfig.getClock(),
                    windowSize
            );
            this.minimumNumberOfCalls = circuitBreakerConfig.getMinimumNumberOfCalls();
        }
        this.failureRateThreshold = circuitBreakerConfig.getFailureRateThreshold();
        this.numberOfNotPermittedCalls = new LongAdder();
    }

    static CircuitBreakerMetrics forClosed(CircuitBreakerConfig circuitBreakerConfig) {
        return new CircuitBreakerMetrics(circuitBreakerConfig.getSlidingWindowSize(),
                CircuitBreakerConfig.SlidingWindowType.TIME_BASED,
                circuitBreakerConfig);
    }

    static CircuitBreakerMetrics forHalfOpen(int permittedNumberOfCallsInHalfOpenState,
                                             CircuitBreakerConfig circuitBreakerConfig) {
        return new CircuitBreakerMetrics(permittedNumberOfCallsInHalfOpenState,
                CircuitBreakerConfig.SlidingWindowType.COUNT_BASED, circuitBreakerConfig);
    }

    public Result onSuccess() {
        Snapshot snapshot = metrics.record(Outcome.SUCCESS);
        return checkIfThresholdsExceeded(snapshot);
    }

    /**
     * Records a failed call and checks if the thresholds are exceeded.
     *
     * @return the result of the check
     */
    public Result onError() {
        Snapshot snapshot = metrics.record(Outcome.ERROR);
        return checkIfThresholdsExceeded(snapshot);
    }

    private Result checkIfThresholdsExceeded(Snapshot snapshot) {
        float failureRateInPercentage = getFailureRate(snapshot);

        if (failureRateInPercentage == -1) {
            return Result.BELOW_MINIMUM_CALLS_THRESHOLD;
        }
        if (failureRateInPercentage >= failureRateThreshold) {
            return Result.FAILURE_RATE_ABOVE_THRESHOLDS;
        }
        return Result.BELOW_THRESHOLDS;
    }


    @Override
    public float getFailureRate() {
        return getFailureRate(metrics.getSnapshot());
    }

    private float getFailureRate(Snapshot snapshot) {
        int bufferedCalls = snapshot.getNumberOfCalls();
        if (bufferedCalls == 0 || bufferedCalls < minimumNumberOfCalls) {
            return -1.0f;
        }
        return snapshot.getNumberOfFailedCalls() * 100.0f / bufferedCalls;
    }

    @Override
    public int getNumberOfFailedCalls() {
        return metrics.getSnapshot().getNumberOfFailedCalls();
    }

    public void onCallNotPermitted() {
        numberOfNotPermittedCalls.increment();
    }
}
