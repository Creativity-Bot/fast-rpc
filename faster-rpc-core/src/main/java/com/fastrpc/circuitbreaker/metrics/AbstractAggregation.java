package com.fastrpc.circuitbreaker.metrics;

import com.fastrpc.circuitbreaker.constant.Outcome;

public abstract class AbstractAggregation {
    protected int numberOfFailedCalls = 0;
    protected int numberOfCalls = 0;

    public void record(Outcome outcome) {
        this.numberOfCalls++;
        switch (outcome) {
            case ERROR:
                numberOfFailedCalls++;
                break;

            default:
                break;
        }
    }

    public int getNumberOfFailedCalls() {
        return numberOfFailedCalls;
    }

    public void setNumberOfFailedCalls(int numberOfFailedCalls) {
        this.numberOfFailedCalls = numberOfFailedCalls;
    }

    public void setNumberOfCalls(int numberOfCalls) {
        this.numberOfCalls = numberOfCalls;
    }

    public int getNumberOfCalls() {
        return numberOfCalls;
    }

    public void removeBucket(AbstractAggregation currentPartialAggregation) {
        numberOfFailedCalls -= currentPartialAggregation.getNumberOfFailedCalls();
        numberOfCalls -= currentPartialAggregation.getNumberOfCalls();
    }
}
