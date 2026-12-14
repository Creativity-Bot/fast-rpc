package com.fastrpc.circuitbreaker.metrics;

public class Snapshot {
    private int numberOfFailedCalls;
    private int numberOfCalls;

    public Snapshot(AbstractAggregation abstractAggregation) {
        this.numberOfFailedCalls = abstractAggregation.getNumberOfFailedCalls();
        this.numberOfCalls = abstractAggregation.getNumberOfCalls();
    }

    public int getNumberOfFailedCalls() {
        return numberOfFailedCalls;
    }

    public void setNumberOfFailedCalls(int numberOfFailedCalls) {
        this.numberOfFailedCalls = numberOfFailedCalls;
    }

    public int getNumberOfCalls() {
        return numberOfCalls;
    }

    public void setNumberOfCalls(int numberOfCalls) {
        this.numberOfCalls = numberOfCalls;
    }

    @Override
    public String toString() {
        return "Snapshot{" +
                "numberOfFailedCalls=" + numberOfFailedCalls +
                ", numberOfCalls=" + numberOfCalls +
                '}';
    }
}
