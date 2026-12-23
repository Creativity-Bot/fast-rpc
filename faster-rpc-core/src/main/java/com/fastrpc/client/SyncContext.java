package com.fastrpc.client;

import lombok.extern.slf4j.Slf4j;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Runs tasks one at a time, in submission order, without a thread of its own: whichever thread finds the queue
 * idle runs everything in it, and the others only enqueue. State touched only by these tasks needs no lock.
 * A task may run on an event loop, so it must not block.
 */
@Slf4j
public final class SyncContext implements Executor {
    private final Queue<Runnable> queue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean draining = new AtomicBoolean();

    @Override
    public void execute(Runnable task) {
        queue.add(task);
        // Checking the queue again after giving up the drain covers a task that was added after the last poll()
        // by a thread that still saw the drain in progress.
        while (!queue.isEmpty() && draining.compareAndSet(false, true)) {
            try {
                Runnable next;
                while ((next = queue.poll()) != null) {
                    runSafely(next);
                }
            } finally {
                draining.set(false);
            }
        }
    }

    private static void runSafely(Runnable task) {
        try {
            task.run();
        } catch (Throwable t) {
            // one broken task must not stop the ones behind it
            log.error("uncaught exception in SyncContext", t);
        }
    }
}
