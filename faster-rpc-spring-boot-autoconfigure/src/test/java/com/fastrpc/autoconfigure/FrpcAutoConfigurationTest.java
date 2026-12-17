package com.fastrpc.autoconfigure;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class FrpcAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(FrpcAutoConfiguration.class));

    @Test
    void circuitBreakerConfigIsBoundFromProperties() {
        runner.withPropertyValues("fastrpc.circuit-breaker.failure-rate-threshold=70",
                        "fastrpc.circuit-breaker.sliding-window-size=20",
                        "fastrpc.circuit-breaker.minimum-number-of-calls=5",
                        "fastrpc.circuit-breaker.permitted-number-of-calls-in-half-open-state=3",
                        "fastrpc.circuit-breaker.wait-duration-in-open-state=15")
                .run(context -> {
                    assertThat(context).hasSingleBean(CircuitBreakerConfig.class);
                    CircuitBreakerConfig config = context.getBean(CircuitBreakerConfig.class);
                    assertThat(config.getFailureRateThreshold()).isEqualTo(70f);
                    assertThat(config.getSlidingWindowSize()).isEqualTo(20);
                    assertThat(config.getMinimumNumberOfCalls()).isEqualTo(5);
                    assertThat(config.getPermittedNumberOfCallsInHalfOpenState()).isEqualTo(3);
                    assertThat(config.getWaitDurationInOpenState()).isEqualTo(15);
                });
    }

    @Test
    void circuitBreakerConfigFallsBackToDefaults() {
        runner.run(context -> {
            CircuitBreakerConfig config = context.getBean(CircuitBreakerConfig.class);
            assertThat(config.getFailureRateThreshold()).isEqualTo(CircuitBreakerConfig.DEFAULT_FAILURE_RATE_THRESHOLD);
            assertThat(config.getWaitDurationInOpenState()).isEqualTo(CircuitBreakerConfig.DEFAULT_WAIT_DURATION_IN_OPEN_STATE);
        });
    }

    @Test
    void invalidCircuitBreakerSettingsFailTheStartup() {
        runner.withPropertyValues("fastrpc.circuit-breaker.failure-rate-threshold=0")
                .run(context -> assertThat(context).hasFailed());
    }
}
