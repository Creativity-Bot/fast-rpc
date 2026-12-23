package com.fastrpc.circuitbreaker.config;

import com.fastrpc.circuitbreaker.constant.StateTransition;
import com.fastrpc.exception.ConnectException;
import com.fastrpc.exception.SerializationException;
import com.fastrpc.exception.TimeoutException;
import com.fastrpc.exception.WriteFailureException;
import lombok.Getter;

import java.nio.channels.ClosedChannelException;
import java.time.Clock;
import java.util.function.Predicate;

/**
 * Immutable circuit breaker configuration. Create instances through {@link #custom()} or
 * {@link #ofDefaults()}; every parameter is validated in the {@link Builder}.
 */
@Getter
public class CircuitBreakerConfig {
    public static final int DEFAULT_FAILURE_RATE_THRESHOLD = 50; // Percentage
    public static final int DEFAULT_WAIT_DURATION_IN_OPEN_STATE = 60; // Seconds
    public static final int DEFAULT_PERMITTED_CALLS_IN_HALF_OPEN_STATE = 10;
    public static final int DEFAULT_MINIMUM_NUMBER_OF_CALLS = 100;
    public static final int DEFAULT_SLIDING_WINDOW_SIZE = 100;
    public static final int DEFAULT_WAIT_DURATION_IN_HALF_OPEN_STATE = 0; // Seconds. It is an optional parameter
    private static final Clock DEFAULT_CLOCK = Clock.systemUTC();

    private static final Predicate<Throwable> DEFAULT_RECORD_EXCEPTION_PREDICATE = throwable ->
            throwable instanceof ConnectException
                    || throwable instanceof WriteFailureException
                    || throwable instanceof TimeoutException
            || throwable instanceof ClosedChannelException;
    private static final Predicate<Throwable> DEFAULT_IGNORE_EXCEPTION_PREDICATE = throwable ->
            throwable instanceof SerializationException;

    public enum SlidingWindowType {
        TIME_BASED, COUNT_BASED
    }

    private final Predicate<Throwable> recordExceptionPredicate;
    private final Predicate<Throwable> ignoreExceptionPredicate;
    private final StateTransition.State initialState;
    private final Clock clock;
    private final int slidingWindowSize;
    private final int minimumNumberOfCalls;
    private final float failureRateThreshold;
    private final int permittedNumberOfCallsInHalfOpenState;
    private final int waitDurationInHalfOpenState;
    private final int waitDurationInOpenState;

    private CircuitBreakerConfig(Builder builder) {
        this.recordExceptionPredicate = builder.recordExceptionPredicate;
        this.ignoreExceptionPredicate = builder.ignoreExceptionPredicate;
        this.initialState = builder.initialState;
        this.clock = builder.clock;
        this.slidingWindowSize = builder.slidingWindowSize;
        this.minimumNumberOfCalls = builder.minimumNumberOfCalls;
        this.failureRateThreshold = builder.failureRateThreshold;
        this.permittedNumberOfCallsInHalfOpenState = builder.permittedNumberOfCallsInHalfOpenState;
        this.waitDurationInHalfOpenState = builder.waitDurationInHalfOpenState;
        this.waitDurationInOpenState = builder.waitDurationInOpenState;
    }

    /**
     * Returns a builder pre-filled with the default values.
     */
    public static Builder custom() {
        return new Builder();
    }

    /**
     * Returns a builder pre-filled with the values of an existing config.
     */
    public static Builder from(CircuitBreakerConfig baseConfig) {
        if (baseConfig == null) {
            throw new IllegalArgumentException("baseConfig must not be null");
        }
        return new Builder(baseConfig);
    }

    /**
     * Returns a config with all default values.
     */
    public static CircuitBreakerConfig ofDefaults() {
        return new Builder().build();
    }

    public static class Builder {
        private Predicate<Throwable> recordExceptionPredicate = DEFAULT_RECORD_EXCEPTION_PREDICATE;
        private Predicate<Throwable> ignoreExceptionPredicate = DEFAULT_IGNORE_EXCEPTION_PREDICATE;
        private StateTransition.State initialState = StateTransition.State.CLOSED;
        private Clock clock = DEFAULT_CLOCK;
        private int slidingWindowSize = DEFAULT_SLIDING_WINDOW_SIZE;
        private int minimumNumberOfCalls = DEFAULT_MINIMUM_NUMBER_OF_CALLS;
        private float failureRateThreshold = DEFAULT_FAILURE_RATE_THRESHOLD;
        private int permittedNumberOfCallsInHalfOpenState = DEFAULT_PERMITTED_CALLS_IN_HALF_OPEN_STATE;
        private int waitDurationInHalfOpenState = DEFAULT_WAIT_DURATION_IN_HALF_OPEN_STATE;
        private int waitDurationInOpenState = DEFAULT_WAIT_DURATION_IN_OPEN_STATE;

        private Builder() {
        }

        private Builder(CircuitBreakerConfig baseConfig) {
            this.recordExceptionPredicate = baseConfig.recordExceptionPredicate;
            this.ignoreExceptionPredicate = baseConfig.ignoreExceptionPredicate;
            this.initialState = baseConfig.initialState;
            this.clock = baseConfig.clock;
            this.slidingWindowSize = baseConfig.slidingWindowSize;
            this.minimumNumberOfCalls = baseConfig.minimumNumberOfCalls;
            this.failureRateThreshold = baseConfig.failureRateThreshold;
            this.permittedNumberOfCallsInHalfOpenState = baseConfig.permittedNumberOfCallsInHalfOpenState;
            this.waitDurationInHalfOpenState = baseConfig.waitDurationInHalfOpenState;
            this.waitDurationInOpenState = baseConfig.waitDurationInOpenState;
        }

        /**
         * Failure rate (in percent) at or above which the circuit breaker opens.
         *
         * @throws IllegalArgumentException if {@code failureRateThreshold <= 0 || failureRateThreshold > 100}
         */
        public Builder failureRateThreshold(float failureRateThreshold) {
            if (failureRateThreshold <= 0 || failureRateThreshold > 100) {
                throw new IllegalArgumentException(
                        "failureRateThreshold must be greater than 0 and not greater than 100, but was "
                                + failureRateThreshold);
            }
            this.failureRateThreshold = failureRateThreshold;
            return this;
        }

        /**
         * Size of the sliding window used while CLOSED, in seconds.
         *
         * @throws IllegalArgumentException if {@code slidingWindowSize < 1}
         */
        public Builder slidingWindowSize(int slidingWindowSize) {
            if (slidingWindowSize < 1) {
                throw new IllegalArgumentException(
                        "slidingWindowSize must be greater than 0, but was " + slidingWindowSize);
            }
            this.slidingWindowSize = slidingWindowSize;
            return this;
        }

        /**
         * Minimum number of calls required before the failure rate is calculated.
         *
         * @throws IllegalArgumentException if {@code minimumNumberOfCalls < 1}
         */
        public Builder minimumNumberOfCalls(int minimumNumberOfCalls) {
            if (minimumNumberOfCalls < 1) {
                throw new IllegalArgumentException(
                        "minimumNumberOfCalls must be greater than 0, but was " + minimumNumberOfCalls);
            }
            this.minimumNumberOfCalls = minimumNumberOfCalls;
            return this;
        }

        /**
         * Number of probe calls permitted while HALF_OPEN.
         *
         * @throws IllegalArgumentException if {@code permittedNumberOfCallsInHalfOpenState < 1}
         */
        public Builder permittedNumberOfCallsInHalfOpenState(int permittedNumberOfCallsInHalfOpenState) {
            if (permittedNumberOfCallsInHalfOpenState < 1) {
                throw new IllegalArgumentException(
                        "permittedNumberOfCallsInHalfOpenState must be greater than 0, but was "
                                + permittedNumberOfCallsInHalfOpenState);
            }
            this.permittedNumberOfCallsInHalfOpenState = permittedNumberOfCallsInHalfOpenState;
            return this;
        }

        /**
         * Time in seconds the circuit breaker stays OPEN before probing again.
         *
         * @throws IllegalArgumentException if {@code waitDurationInOpenState < 1}
         */
        public Builder waitDurationInOpenState(int waitDurationInOpenState) {
            if (waitDurationInOpenState < 1) {
                throw new IllegalArgumentException(
                        "waitDurationInOpenState must be at least 1 second, but was " + waitDurationInOpenState);
            }
            this.waitDurationInOpenState = waitDurationInOpenState;
            return this;
        }

        /**
         * Optional time in seconds allowed in HALF_OPEN; 0 means no limit.
         *
         * @throws IllegalArgumentException if {@code waitDurationInHalfOpenState < 0}
         */
        public Builder waitDurationInHalfOpenState(int waitDurationInHalfOpenState) {
            if (waitDurationInHalfOpenState < 0) {
                throw new IllegalArgumentException(
                        "waitDurationInHalfOpenState must not be negative, but was " + waitDurationInHalfOpenState);
            }
            this.waitDurationInHalfOpenState = waitDurationInHalfOpenState;
            return this;
        }

        /**
         * @throws IllegalArgumentException if {@code initialState} is null
         */
        public Builder initialState(StateTransition.State initialState) {
            if (initialState == null) {
                throw new IllegalArgumentException("initialState must not be null");
            }
            this.initialState = initialState;
            return this;
        }

        /**
         * @throws IllegalArgumentException if {@code clock} is null
         */
        public Builder clock(Clock clock) {
            if (clock == null) {
                throw new IllegalArgumentException("clock must not be null");
            }
            this.clock = clock;
            return this;
        }

        /**
         * Decides which exceptions are recorded as failures.
         *
         * @throws IllegalArgumentException if the predicate is null
         */
        public Builder recordExceptionPredicate(Predicate<Throwable> recordExceptionPredicate) {
            if (recordExceptionPredicate == null) {
                throw new IllegalArgumentException("recordExceptionPredicate must not be null");
            }
            this.recordExceptionPredicate = recordExceptionPredicate;
            return this;
        }

        /**
         * Decides which exceptions are ignored (neither success nor failure).
         *
         * @throws IllegalArgumentException if the predicate is null
         */
        public Builder ignoreExceptionPredicate(Predicate<Throwable> ignoreExceptionPredicate) {
            if (ignoreExceptionPredicate == null) {
                throw new IllegalArgumentException("ignoreExceptionPredicate must not be null");
            }
            this.ignoreExceptionPredicate = ignoreExceptionPredicate;
            return this;
        }

        public CircuitBreakerConfig build() {
            return new CircuitBreakerConfig(this);
        }
    }
}
