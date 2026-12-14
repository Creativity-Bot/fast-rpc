package com.fastrpc.circuitbreaker.constant;

import com.fastrpc.exception.IllegalStateTransitionException;

import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

public enum StateTransition {
  CLOSED_TO_CLOSED(State.CLOSED, State.CLOSED),
  CLOSED_TO_OPEN(State.CLOSED, State.OPEN),
  HALF_OPEN_TO_HALF_OPEN(State.HALF_OPEN, State.HALF_OPEN),
  HALF_OPEN_TO_CLOSED(State.HALF_OPEN, State.CLOSED),
  HALF_OPEN_TO_OPEN(State.HALF_OPEN, State.OPEN),
  OPEN_TO_OPEN(State.OPEN, State.OPEN),
  OPEN_TO_CLOSED(State.OPEN, State.CLOSED),
  OPEN_TO_HALF_OPEN(State.OPEN, State.HALF_OPEN);


  private static final Map<Map.Entry<State, State>, StateTransition> STATE_TRANSITION_MAP = Arrays
          .stream(StateTransition.values())
          .collect(Collectors.toMap(v -> Map.entry(v.fromState, v.toState), Function.identity()));
  private final State fromState;
  private final State toState;

  StateTransition(State fromState, State toState) {
    this.fromState = fromState;
    this.toState = toState;
  }

  public static StateTransition transitionBetween(String name, State fromState,
                                                  State toState) {
    final StateTransition stateTransition = STATE_TRANSITION_MAP
            .get(Map.entry(fromState, toState));
    if (stateTransition == null) {
      throw new IllegalStateTransitionException(name, fromState, toState);
    }
    return stateTransition;
  }

  public State getFromState() {
    return fromState;
  }

  public State getToState() {
    return toState;
  }

  public static boolean isInternalTransition(final StateTransition transition) {
    return transition.getToState() == transition.getFromState();
  }

  @Override
  public String toString() {
    return String.format("State transition from %s to %s", fromState, toState);
  }

  public enum State {
    CLOSED,
    HALF_OPEN,
    OPEN;
  }
}



