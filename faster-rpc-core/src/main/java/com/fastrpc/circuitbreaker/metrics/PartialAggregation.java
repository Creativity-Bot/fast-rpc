package com.fastrpc.circuitbreaker.metrics;

public class PartialAggregation extends AbstractAggregation{
    private long epochSeconds;

    public PartialAggregation(long epochSeconds) {
        this.epochSeconds = epochSeconds;
    }

    public long getEpochSeconds() {
        return epochSeconds;
    }

    public void reset(long epochSeconds) {
        this.epochSeconds = epochSeconds;
        this.numberOfFailedCalls = 0;
        this.numberOfCalls = 0;
    }
}
