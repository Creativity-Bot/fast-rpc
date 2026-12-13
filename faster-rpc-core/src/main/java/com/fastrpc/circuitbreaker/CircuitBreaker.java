package com.fastrpc.circuitbreaker;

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
    void onError(Exception e);


    interface Metrics {

        float getFailureRate();

        int getNumberOfFailedCalls();
    }
}
