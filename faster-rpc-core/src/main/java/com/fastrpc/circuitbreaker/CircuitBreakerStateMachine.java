package com.fastrpc.circuitbreaker;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.circuitbreaker.constant.Result;
import com.fastrpc.circuitbreaker.constant.StateTransition;
import lombok.extern.slf4j.Slf4j;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.UnaryOperator;

import static java.time.temporal.ChronoUnit.MILLIS;

@Slf4j
public class CircuitBreakerStateMachine implements CircuitBreaker {

    private final AtomicReference<CircuitBreakerState> stateReference;
    private final CircuitBreakerConfig circuitBreakerConfig;
    private final Clock clock;
    private final ReentrantLock lock = new ReentrantLock();

    public CircuitBreakerStateMachine(CircuitBreakerConfig circuitBreakerConfig) {
        this.circuitBreakerConfig = circuitBreakerConfig;
        this.stateReference = new AtomicReference<>(getCircuitBreakerStateObjectFromState(circuitBreakerConfig.getInitialState()));
        this.clock = circuitBreakerConfig.getClock();
    }


    private CircuitBreakerState getCircuitBreakerStateObjectFromState(StateTransition.State state){
        return switch (state) {
            case CLOSED -> new ClosedState();
            case HALF_OPEN -> new HalfOpenState(0);
            case OPEN -> new OpenState(1, circuitBreakerConfig.getWaitDurationInOpenState(), CircuitBreakerMetrics.forClosed(circuitBreakerConfig));
        };
    }

    private interface CircuitBreakerState {

        boolean acquirePermission();

        void releasePermission();

        void onError(Throwable throwable);

        void onSuccess();

        int attempts();

        StateTransition.State getState();

        CircuitBreakerMetrics getMetrics();
    }

    private class ClosedState implements CircuitBreakerState {
        private final CircuitBreakerMetrics metrics;
        private final AtomicBoolean isClosed;

        public ClosedState() {
            this.metrics = CircuitBreakerMetrics.forClosed(circuitBreakerConfig);
            this.isClosed = new AtomicBoolean(true);
        }

        @Override
        public boolean acquirePermission() {
            return isClosed.get();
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
        public boolean acquirePermission() {
            if (permittedNumberOfCalls.getAndUpdate((current) -> current > 0 ? --current : current) >= 0) {
                return true;
            }
            return false;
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
            return 0;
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
        public boolean acquirePermission() {
            if (clock.instant().isAfter(retryAfterWaitDuration)) {
                toHalfOpenState();
                boolean callPermitted = stateReference.get().acquirePermission();
                if (!callPermitted) {
                    metrics.onCallNotPermitted();
                }
                return callPermitted;
            }
            metrics.onCallNotPermitted();
            return false;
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
            StateTransition.transitionBetween(currentState.getState(), newState);
            return newStateGenerator.apply(currentState);
        });
        log.debug("transit from current state {} to new state {}", previousState.getState(), newState);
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
    public void onError(Exception e) {
        stateReference.get().onError(e);
    }
}
