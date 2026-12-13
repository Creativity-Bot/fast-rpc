package com.fastrpc.circuitbreaker.metrics;

import com.fastrpc.circuitbreaker.constant.Outcome;

import java.time.Clock;
import java.util.concurrent.locks.ReentrantLock;

public class TimeBasedMetrics implements Metrics {

    private final Clock clock;
    private final int timeWindowSize;
    private final PartialAggregation[] slidingWindow;
    private final TotalAggregation totalAggregation;
    private int headIndex;
    private ReentrantLock lock = new ReentrantLock();


    public TimeBasedMetrics(Clock clock, int timeWindowSize) {
        this.clock = clock;
        this.timeWindowSize = timeWindowSize;
        this.slidingWindow = new PartialAggregation[timeWindowSize];
        this.totalAggregation = new TotalAggregation();
        long startEpoch = this.clock.instant().getEpochSecond();
        for (int i = 0; i < timeWindowSize; i++) {
            this.slidingWindow[i] = new PartialAggregation(startEpoch++);
        }
        this.headIndex = 0;
    }

    @Override
    public Snapshot record(Outcome outcome) {
        lock.lock();
        try {
            totalAggregation.record(outcome);
            moveWindowToCurrentEpochSecond(getLatestPartialAggregation())
                    .record(outcome);
            return new Snapshot(totalAggregation);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Snapshot getSnapshot() {
        lock.lock();
        try {
            moveWindowToCurrentEpochSecond(getLatestPartialAggregation());
            return new Snapshot(totalAggregation);
        } finally {
            lock.unlock();
        }
    }

    private PartialAggregation moveWindowToCurrentEpochSecond(PartialAggregation latestPartialAggregation) {
        // 拿到当前时间，然后判断当前时间和记录过的最新时间的差距， 然后循环删除已经过期的
        long currentEpochSecond = clock.instant().getEpochSecond();
        long headEpochSecond = latestPartialAggregation.getEpochSeconds();
        long differenceInSeconds = currentEpochSecond - headEpochSecond;
        if (differenceInSeconds == 0) {
            return latestPartialAggregation;
        }
        long secondsToMoveTheWindow = Math.min(differenceInSeconds, timeWindowSize);
        PartialAggregation currentPartialAggregation;
        do {
            currentPartialAggregation = getLatestPartialAggregation();
            totalAggregation.removeBucket(currentPartialAggregation);
            currentPartialAggregation.reset(currentEpochSecond - secondsToMoveTheWindow);
            moveHeadIndexByOne();
            secondsToMoveTheWindow--;
        } while (secondsToMoveTheWindow > 0);
        return getLatestPartialAggregation();
    }

    private void moveHeadIndexByOne() {
        headIndex = (headIndex + 1) % timeWindowSize;
    }

    private PartialAggregation getLatestPartialAggregation() {
        return slidingWindow[headIndex];
    }
}
