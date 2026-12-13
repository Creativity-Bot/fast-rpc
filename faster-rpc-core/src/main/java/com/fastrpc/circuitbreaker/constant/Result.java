package com.fastrpc.circuitbreaker.constant;

public enum Result {
    BELOW_MINIMUM_CALLS_THRESHOLD,
    FAILURE_RATE_ABOVE_THRESHOLDS,
    BELOW_THRESHOLDS
}
