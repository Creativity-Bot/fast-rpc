package com.fastrpc.circuitbreaker.config;

import com.fastrpc.circuitbreaker.constant.StateTransition;
import lombok.Data;

import java.time.Clock;

@Data
public class CircuitBreakerConfig {
    public static final int DEFAULT_FAILURE_RATE_THRESHOLD = 50; // Percentage
    public static final int DEFAULT_WAIT_DURATION_IN_OPEN_STATE = 60; // Seconds
    public static final int DEFAULT_PERMITTED_CALLS_IN_HALF_OPEN_STATE = 10;
    public static final int DEFAULT_MINIMUM_NUMBER_OF_CALLS = 100;
    public static final int DEFAULT_SLIDING_WINDOW_SIZE = 100;
    public static final int DEFAULT_WAIT_DURATION_IN_HALF_OPEN_STATE = 0; // Seconds. It is an optional parameter
    private static final Clock DEFAULT_CLOCK = Clock.systemUTC();

    public enum SlidingWindowType {
        TIME_BASED, COUNT_BASED
    }

    private StateTransition.State initialState = StateTransition.State.CLOSED;
    private transient Clock clock = DEFAULT_CLOCK;
    private int slidingWindowSize = DEFAULT_SLIDING_WINDOW_SIZE;
    private int minimumNumberOfCalls = DEFAULT_MINIMUM_NUMBER_OF_CALLS;
    private float failureRateThreshold = DEFAULT_FAILURE_RATE_THRESHOLD;
    private int permittedNumberOfCallsInHalfOpenState = DEFAULT_PERMITTED_CALLS_IN_HALF_OPEN_STATE;
    private int waitDurationInHalfOpenState = DEFAULT_WAIT_DURATION_IN_HALF_OPEN_STATE;
    private int waitDurationInOpenState = DEFAULT_WAIT_DURATION_IN_OPEN_STATE;

}
