package com.fastrpc.circuitbreaker.metrics;

import com.fastrpc.circuitbreaker.constant.Outcome;

public interface Metrics {
    Snapshot record(Outcome outcome);

    Snapshot getSnapshot();
}
