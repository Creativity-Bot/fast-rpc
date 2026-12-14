package com.fastrpc.circuitbreaker.metrics;

import com.fastrpc.circuitbreaker.constant.Outcome;

import java.util.concurrent.locks.ReentrantLock;

public class CountBasedMetrics implements Metrics {
    private final int windowSize;
    private final Measurement[] slidingWindow;
    private final TotalAggregation totalAggregation;
    private int headIndex = 0;
    private ReentrantLock lock = new ReentrantLock();


    public CountBasedMetrics(int windowSize) {
        this.windowSize = windowSize;
        this.totalAggregation = new TotalAggregation();
        this.slidingWindow = new Measurement[windowSize];
        for (int i = 0; i < windowSize; i++) {
            slidingWindow[i] = new Measurement();
        }
    }

    @Override
    public Snapshot record(Outcome outcome) {
        lock.lock();

        try {
            totalAggregation.record(outcome);
            moveWindowByOne().record(outcome);
            return new Snapshot(totalAggregation);
        } finally {
            lock.unlock();
        }
    }
    @Override
    public Snapshot getSnapshot() {
        lock.lock();

        try {
            return new Snapshot(totalAggregation);
        } finally {
            lock.unlock();
        }
    }

    private Measurement moveWindowByOne() {
        Measurement currentMeasurement = getLatestMeasurement();
        totalAggregation.removeBucket(currentMeasurement);
        currentMeasurement.reset();
        moveHeadIndexByOne(); // move to next one
        return currentMeasurement; // return current one
    }

    /**
     * Returns the head partial aggregation of the circular array.
     *
     * @return the head partial aggregation of the circular array
     */
    private Measurement getLatestMeasurement() {
        return slidingWindow[headIndex];
    }

    /**
     * Moves the headIndex to the next bucket.
     */
    void moveHeadIndexByOne() {
        this.headIndex = (headIndex + 1) % windowSize;
    }
}
