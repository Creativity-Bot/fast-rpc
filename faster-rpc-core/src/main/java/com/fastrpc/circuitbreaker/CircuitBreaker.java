package com.fastrpc.circuitbreaker;

import com.fastrpc.circuitbreaker.constant.StateTransition;
import com.fastrpc.functions.CheckedSupplier;


public interface CircuitBreaker {

    static CheckedSupplier<?> decorateCheckedRunnable(CircuitBreaker circuitBreaker, CheckedSupplier<?> supplier) {
        return () -> {
            circuitBreaker.acquirePermission();
            Object o = null;
            try {
                o = supplier.get(); 
                circuitBreaker.onSuccess();
            } catch (Exception exception) {
                circuitBreaker.onError(exception);
                throw exception;
            }
            return o;
        };
    }

    void acquirePermission();
    void releasePermission();
    void onSuccess();
    void onError(Throwable t);
    String getName();
    StateTransition.State getState();

    interface CircuitBreakerState {

        boolean tryAcquirePermission();

        void acquirePermission();

        void releasePermission();

        void onError(Throwable throwable);

        void onSuccess();

        int attempts();

        StateTransition.State getState();

        CircuitBreakerMetrics getMetrics();
    }

    interface Metrics {

        float getFailureRate();

        int getNumberOfFailedCalls();
    }
}
