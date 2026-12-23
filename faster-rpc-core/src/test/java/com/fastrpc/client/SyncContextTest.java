package com.fastrpc.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncContextTest {

    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void runsEveryTaskOneAtATime() throws Exception {
        int threads = 16;
        int tasksPerThread = 20_000;
        SyncContext sync = new SyncContext();
        // not thread-safe on purpose: overlapping tasks would lose increments
        int[] counter = new int[1];
        CountDownLatch executed = new CountDownLatch(threads * tasksPerThread);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            for (int t = 0; t < threads; t++) {
                executor.execute(() -> {
                    for (int i = 0; i < tasksPerThread; i++) {
                        sync.execute(() -> {
                            counter[0]++;
                            executed.countDown();
                        });
                    }
                });
            }
            // no later task is submitted, so a task stranded in the queue would fail this
            assertTrue(executed.await(20, TimeUnit.SECONDS));
            assertEquals(threads * tasksPerThread, counter[0]);
        } finally {
            executor.shutdownNow();
        }
    }

    /** Two threads race with one task each, so a missed wake-up is not hidden by a later submission. */
    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void neverStrandsTheLastTask() throws Exception {
        int rounds = 200_000;
        SyncContext sync = new SyncContext();
        int[] counter = new int[1];
        AtomicInteger arrived = new AtomicInteger();
        AtomicInteger finished = new AtomicInteger();
        Thread other = new Thread(() -> {
            for (int round = 1; round <= rounds; round++) {
                raceOnce(sync, counter, arrived, finished, round);
            }
        });
        other.setDaemon(true);
        other.start();
        for (int round = 1; round <= rounds; round++) {
            raceOnce(sync, counter, arrived, finished, round);
            // both execute() calls have returned, so both tasks must have run
            assertEquals(round * 2, counter[0], "a task was left in the queue in round " + round);
        }
    }

    private static void raceOnce(SyncContext sync, int[] counter, AtomicInteger arrived, AtomicInteger finished, int round) {
        arrived.incrementAndGet();
        while (arrived.get() < round * 2) {
            Thread.onSpinWait();
        }
        sync.execute(() -> counter[0]++);
        finished.incrementAndGet();
        while (finished.get() < round * 2) {
            Thread.onSpinWait();
        }
    }

    @Test
    void nestedTaskRunsAfterTheCurrentOneAndAFailureDoesNotStopTheRest() {
        SyncContext sync = new SyncContext();
        List<String> order = new ArrayList<>();
        sync.execute(() -> {
            sync.execute(() -> order.add("nested"));
            order.add("outer");
            throw new IllegalStateException("expected by the test");
        });
        assertEquals(List.of("outer", "nested"), order);
    }
}
