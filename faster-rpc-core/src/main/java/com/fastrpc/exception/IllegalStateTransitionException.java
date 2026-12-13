package com.fastrpc.exception;

import com.fastrpc.circuitbreaker.constant.StateTransition;
import lombok.Getter;

@Getter
public class IllegalStateTransitionException extends RuntimeException {
    private StateTransition.State fromState;
    private StateTransition.State toState;
    public IllegalStateTransitionException(StateTransition.State fromState, StateTransition.State toState) {
        super(String
                .format("CircuitBreaker tried an illegal state transition from %s to %s",
                        fromState.toString(), toState.toString()));
        this.fromState = fromState;
        this.toState = toState;
    }
}
