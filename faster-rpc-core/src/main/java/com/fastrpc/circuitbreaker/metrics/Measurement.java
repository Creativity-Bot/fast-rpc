package com.fastrpc.circuitbreaker.metrics;

public class Measurement extends AbstractAggregation{
    public void reset() {
        this.numberOfCalls = 0;
        this.numberOfFailedCalls = 0;
    }
}
