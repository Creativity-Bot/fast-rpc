package com.fastrpc.circuitbreaker;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.circuitbreaker.constant.Result;
import com.fastrpc.circuitbreaker.constant.StateTransition;
import com.fastrpc.exception.CallNotPermittedException;
import lombok.extern.slf4j.Slf4j;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static java.time.temporal.ChronoUnit.MILLIS;

@Slf4j
public class CircuitBreakerStateMachine implements CircuitBreaker {

    private final String name;
    private final AtomicReference<CircuitBreakerState> stateReference;
    private final CircuitBreakerConfig circuitBreakerConfig;
    private final Clock clock;
    private final ReentrantLock lock = new ReentrantLock();

    public CircuitBreakerStateMachine(String name, CircuitBreakerConfig circuitBreakerConfig) {
        this.name = name;
        this.circuitBreakerConfig = circuitBreakerConfig;
        this.clock = circuitBreakerConfig.getClock();
        this.stateReference = new AtomicReference<>(getCircuitBreakerStateObjectFromState(circuitBreakerConfig.getInitialState()));
    }


    private CircuitBreakerState getCircuitBreakerStateObjectFromState(StateTransition.State state){
        return switch (state) {
            case CLOSED -> new ClosedState();
            case HALF_OPEN -> new HalfOpenState(0);
            case OPEN -> new OpenState(1, Duration.ofSeconds(circuitBreakerConfig.getWaitDurationInOpenState()), CircuitBreakerMetrics.forClosed(circuitBreakerConfig));
        };
    }

    private class ClosedState implements CircuitBreakerState {
        private final CircuitBreakerMetrics metrics;
        private final AtomicBoolean isClosed;

        public ClosedState() {
            this.metrics = CircuitBreakerMetrics.forClosed(circuitBreakerConfig);
            this.isClosed = new AtomicBoolean(true);
        }

        @Override
        public boolean tryAcquirePermission() {
            return isClosed.get();
        }

        @Override
        public void acquirePermission() {
        }

        @Override
        public void releasePermission() {
            // no ops
        }

        @Override
        public void onError(Throwable throwable) {
            Result result = this.metrics.onError();
            checkIfThresholdsExceeded(result);
        }

        @Override
        public void onSuccess() {
            Result result = this.metrics.onSuccess();
            checkIfThresholdsExceeded(result);
        }

        @Override
        public int attempts() {
            return 0;
        }

        @Override
        public StateTransition.State getState() {
            return StateTransition.State.CLOSED;
        }

        @Override
        public CircuitBreakerMetrics getMetrics() {
            return metrics;
        }

        private void checkIfThresholdsExceeded(Result result) {
            if (Result.FAILURE_RATE_ABOVE_THRESHOLDS == result && isClosed.compareAndSet(true, false)) {
                transitionToOpenState();
            }
        }
    }

    private class HalfOpenState implements CircuitBreakerState {
        private final CircuitBreakerMetrics metrics;
        private final AtomicBoolean isHalfOpen;
        private final int attempts;
        private final AtomicInteger permittedNumberOfCalls;

        public HalfOpenState(int attempts) {
            this.attempts = attempts;
            this.permittedNumberOfCalls = new AtomicInteger(circuitBreakerConfig.getPermittedNumberOfCallsInHalfOpenState());
            this.metrics = CircuitBreakerMetrics.forHalfOpen(circuitBreakerConfig.getPermittedNumberOfCallsInHalfOpenState(), circuitBreakerConfig);
            this.isHalfOpen = new AtomicBoolean(true);
        }

        @Override
        public boolean tryAcquirePermission() {
            if (permittedNumberOfCalls.getAndUpdate((current) -> current > 0 ? --current : current) > 0) {
                return true;
            }
            return false;
        }

        @Override
        public void acquirePermission() {
            if(!tryAcquirePermission()){
                throw CallNotPermittedException.createCallNotPermittedException(CircuitBreakerStateMachine.this);
            }
        }

        @Override
        public void releasePermission() {
            permittedNumberOfCalls.incrementAndGet();
        }

        @Override
        public void onError(Throwable throwable) {
            checkIfThresholdsExceeded(metrics.onError());
        }

        @Override
        public void onSuccess() {
            checkIfThresholdsExceeded(metrics.onSuccess());
        }

        private void checkIfThresholdsExceeded(Result result) {
            if (Result.FAILURE_RATE_ABOVE_THRESHOLDS == result && isHalfOpen.compareAndSet(true, false)) {
                transitionToOpenState();
            }
            if (Result.BELOW_THRESHOLDS  == result && isHalfOpen.compareAndSet(true, false)) {
                transitionToClosedState();
            }
        }

        @Override
        public int attempts() {
            return attempts;
        }

        @Override
        public StateTransition.State getState() {
            return StateTransition.State.HALF_OPEN;
        }

        @Override
        public CircuitBreakerMetrics getMetrics() {
            return metrics;
        }
    }

    private class OpenState implements CircuitBreakerState {

        private final int attempts;
        private final Instant retryAfterWaitDuration;
        private final CircuitBreakerMetrics metrics;
        private final AtomicBoolean isOpen;

        public OpenState(final int attempts, final Duration waitDuration, CircuitBreakerMetrics circuitBreakerMetrics) {
            this(attempts, waitDuration.toMillis(), circuitBreakerMetrics);
        }

        private OpenState(final int attempts, final long waitDurationInMillis, CircuitBreakerMetrics circuitBreakerMetrics) {
            this(attempts, clock.instant().plus(waitDurationInMillis, MILLIS),
                    circuitBreakerMetrics);
        }

        private OpenState(final int attempts, final Instant waitUntil, CircuitBreakerMetrics circuitBreakerMetrics) {
            this.attempts = attempts;
            this.retryAfterWaitDuration = waitUntil;
            this.metrics = circuitBreakerMetrics;
            this.isOpen = new AtomicBoolean(true);
        }

        @Override
        public boolean tryAcquirePermission() {
            if (clock.instant().isAfter(retryAfterWaitDuration)) {
                toHalfOpenState();
                boolean callPermitted = stateReference.get().tryAcquirePermission();
                if (!callPermitted) {
                    metrics.onCallNotPermitted();
                }
                return callPermitted;
            }
            metrics.onCallNotPermitted();
            return false;
        }

        @Override
        public void acquirePermission() {
            if(!tryAcquirePermission()){
                throw CallNotPermittedException.createCallNotPermittedException(CircuitBreakerStateMachine.this);
            }
        }

        @Override
        public void releasePermission() {
            // no ops
        }

        @Override
        public void onError(Throwable throwable) {
            metrics.onError();
        }

        @Override
        public void onSuccess() {
            metrics.onSuccess();
        }

        @Override
        public int attempts() {
            return attempts;
        }

        @Override
        public StateTransition.State getState() {
            return StateTransition.State.OPEN;
        }

        @Override
        public CircuitBreakerMetrics getMetrics() {
            return metrics;
        }

        private void toHalfOpenState() {
            lock.lock();

            try {
                if (isOpen.compareAndSet(true, false)) {
                    transitionToHalfOpenState();
                }
            } finally {
                lock.unlock();
            }
        }
    }

    public void transitionToClosedState() {
        stateTransition(StateTransition.State.CLOSED,
                currentState -> new ClosedState());
    }

    public void transitionToHalfOpenState() {
        stateTransition(StateTransition.State.HALF_OPEN,
                currentState -> new HalfOpenState(currentState.attempts()));
    }

    public void transitionToOpenState(){
        stateTransition(StateTransition.State.OPEN,
                currentState -> new OpenState(currentState.attempts() + 1, Duration.ofSeconds(circuitBreakerConfig.getWaitDurationInOpenState()), currentState.getMetrics()));
    }

    private void stateTransition(StateTransition.State newState,
                                 UnaryOperator<CircuitBreakerState> newStateGenerator) {
        CircuitBreakerState previousState = stateReference.getAndUpdate(currentState -> {
            StateTransition.transitionBetween(getName(), currentState.getState(), newState);
            return newStateGenerator.apply(currentState);
        });
        log.debug("CircuitBreaker '{}' transit from current state {} to new state {}", name, previousState.getState(), newState);
    }

    @Override
    public boolean tryAcquirePermission() {
        return stateReference.get().tryAcquirePermission();
    }

    @Override
    public void acquirePermission() {
        try {
            stateReference.get().acquirePermission();
        } catch (Exception e) {
            throw e;
        }
    }

    @Override
    public void releasePermission() {
        stateReference.get().releasePermission();
    }

    @Override
    public void onSuccess() {
        stateReference.get().onSuccess();
    }

    @Override
    public void onError(Throwable throwable) {
        handleThrowable(throwable);
    }

    private void handleThrowable(Throwable throwable) {
        if (evaluatePredicate(circuitBreakerConfig.getIgnoreExceptionPredicate(), throwable)) {
            log.debug("CircuitBreaker '{}' ignored an exception:", name, throwable);
            releasePermission();
            return;
        }
        if (evaluatePredicate(circuitBreakerConfig.getRecordExceptionPredicate(), throwable)) {
            log.debug("CircuitBreaker '{}' recorded an exception as failure:", name, throwable);
            stateReference.get().onError(throwable);
        } else {
            log.debug("CircuitBreaker '{}' recorded an exception as success:", name, throwable);
            stateReference.get().onSuccess();
        }
    }

    private <T> boolean evaluatePredicate(Predicate<T> predicate, T value) {
        try {
            return predicate.test(value);
        } catch (Exception predicateException) {
            releasePermission();
            throw predicateException;
        }
    }


    @Override
    public String getName() {
        return this.name;
    }

    @Override
    public StateTransition.State getState() {
        return stateReference.get().getState();
    }

    @Override
    public String toString() {
        return String.format("CircuitBreaker '%s'", this.name);
    }
}
