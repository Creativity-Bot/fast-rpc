package com.fastrpc.exception;

import com.fastrpc.circuitbreaker.constant.StateTransition;
import lombok.Getter;

@Getter
public class IllegalStateTransitionException extends RuntimeException {
    private final String name;
    private final StateTransition.State fromState;
    private final StateTransition.State toState;

    public IllegalStateTransitionException(String name, StateTransition.State fromState, StateTransition.State toState) {
        super(String
                .format("CircuitBreaker '%s' tried an illegal state transition from %s to %s",
                        name, fromState.toString(), toState.toString()));
        this.name = name;
        this.fromState = fromState;
        this.toState = toState;
    }
}
