package com.fastrpc.autoconfigure;

import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.Map;

@ConfigurationProperties(prefix = "fastrpc")
public class FrpcProperties {

    private final Map<String, Client> clients = new LinkedHashMap<>();

    private final Registry registry = new Registry();

    private final Discovery discovery  = new Discovery();

    private final Server server = new Server();

    private final RateLimit rateLimit = new RateLimit();

    private String loadBalance = "round-robin";

    private final CircuitBreaker circuitBreaker = new CircuitBreaker();

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public Map<String, Client> getClients() {
        return clients;
    }

    public String getLoadBalance() {
        return loadBalance;
    }
    public void setLoadBalance(String loadBalance) {
        this.loadBalance = loadBalance;
    }

    public Registry getRegistry() {
        return registry;
    }

    public Discovery getDiscovery() {
        return discovery;
    }

    public Server getServer() {
        return server;
    }

    public RateLimit getRateLimit() {
        return rateLimit;
    }

    /**
     * One named client, bound from {@code fastrpc.client.<name>}.
     */
    public static class Client {

        /** {@code dns://host:port} or {@code discovery://service-name}. */
        private String address;

        public String getAddress() {
            return address;
        }

        public void setAddress(String address) {
            this.address = address;
        }
    }

    public static class Registry {

        private String address = "127.0.0.1:2181";

        public String getAddress() {
            return address;
        }

        public void setAddress(String address) {
            this.address = address;
        }
    }

    public static class Discovery {

        private String address = "127.0.0.1:2181";

        public String getAddress() {
            return address;
        }

        public void setAddress(String address) {
            this.address = address;
        }
    }

    public static class Loadbalance {

        private String policy = "round-robin";

        public String getPolicy() {
            return policy;
        }
    }

    public static class Server {

        private String name;

        private boolean enabled = false;

        private String ip = "localhost";

        private int port = 9527;

        private int workerThreads = 4;

        private int handlerThreads = 16;

        private int serviceThreads = 16;

        private long readIdleSeconds = 15;

        private long writeIdleSeconds = 0;

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getIp() {
            return ip;
        }

        public void setIp(String ip) {
            this.ip = ip;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }

        public int getWorkerThreads() {
            return workerThreads;
        }

        public void setWorkerThreads(int workerThreads) {
            this.workerThreads = workerThreads;
        }

        public int getHandlerThreads() {
            return handlerThreads;
        }

        public void setHandlerThreads(int handlerThreads) {
            this.handlerThreads = handlerThreads;
        }

        public int getServiceThreads() {
            return serviceThreads;
        }

        public void setServiceThreads(int serviceThreads) {
            this.serviceThreads = serviceThreads;
        }

        public long getReadIdleSeconds() {
            return readIdleSeconds;
        }

        public void setReadIdleSeconds(long readIdleSeconds) {
            this.readIdleSeconds = readIdleSeconds;
        }

        public long getWriteIdleSeconds() {
            return writeIdleSeconds;
        }

        public void setWriteIdleSeconds(long writeIdleSeconds) {
            this.writeIdleSeconds = writeIdleSeconds;
        }
    }

    public static class RateLimit {

        private double permitsPerSecond = 100;

        private double capacity = 100;

        public double getPermitsPerSecond() {
            return permitsPerSecond;
        }

        public void setPermitsPerSecond(double permitsPerSecond) {
            this.permitsPerSecond = permitsPerSecond;
        }

        public double getCapacity() {
            return capacity;
        }

        public void setCapacity(double capacity) {
            this.capacity = capacity;
        }
    }

    /**
     * Client side circuit breaker settings. Every provider node gets its own circuit breaker
     * created from these values. Invalid values fail the application start.
     */
    public static class CircuitBreaker {

        /** Failure rate in percent, at or above which a circuit breaker opens. */
        private float failureRateThreshold = CircuitBreakerConfig.DEFAULT_FAILURE_RATE_THRESHOLD;

        /** Size of the sliding window in seconds. */
        private int slidingWindowSize = CircuitBreakerConfig.DEFAULT_SLIDING_WINDOW_SIZE;

        /** Minimum number of calls in the window before the failure rate is evaluated. */
        private int minimumNumberOfCalls = CircuitBreakerConfig.DEFAULT_MINIMUM_NUMBER_OF_CALLS;

        /** Number of probe calls allowed while half open. */
        private int permittedNumberOfCallsInHalfOpenState = CircuitBreakerConfig.DEFAULT_PERMITTED_CALLS_IN_HALF_OPEN_STATE;

        /** Seconds a circuit breaker stays open before probing again. */
        private int waitDurationInOpenState = CircuitBreakerConfig.DEFAULT_WAIT_DURATION_IN_OPEN_STATE;

        public float getFailureRateThreshold() {
            return failureRateThreshold;
        }

        public void setFailureRateThreshold(float failureRateThreshold) {
            this.failureRateThreshold = failureRateThreshold;
        }

        public int getSlidingWindowSize() {
            return slidingWindowSize;
        }

        public void setSlidingWindowSize(int slidingWindowSize) {
            this.slidingWindowSize = slidingWindowSize;
        }

        public int getMinimumNumberOfCalls() {
            return minimumNumberOfCalls;
        }

        public void setMinimumNumberOfCalls(int minimumNumberOfCalls) {
            this.minimumNumberOfCalls = minimumNumberOfCalls;
        }

        public int getPermittedNumberOfCallsInHalfOpenState() {
            return permittedNumberOfCallsInHalfOpenState;
        }

        public void setPermittedNumberOfCallsInHalfOpenState(int permittedNumberOfCallsInHalfOpenState) {
            this.permittedNumberOfCallsInHalfOpenState = permittedNumberOfCallsInHalfOpenState;
        }

        public int getWaitDurationInOpenState() {
            return waitDurationInOpenState;
        }

        public void setWaitDurationInOpenState(int waitDurationInOpenState) {
            this.waitDurationInOpenState = waitDurationInOpenState;
        }
    }
}
