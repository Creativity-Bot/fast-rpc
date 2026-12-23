# Faster RPC

Faster RPC is a small Java RPC framework. A call on a local interface is sent over one Netty connection, matched by request id, and invoked on the provider by reflection. A Spring Boot starter wires the client proxy and, when enabled, the server.

A client reaches a provider in one of two ways:

- `direct://host:port` opens a connection to that address. On Kubernetes, a Service DNS name resolves to the Service ClusterIP.
- `discovery://application-name` loads the address list for that application name and picks one with the load balancer.

The example application is both a provider and a caller. It exposes `GET /hello` on Tomcat, then calls the same service through a direct client.

## What it does

- Custom binary frames: magic number, version, message type, flags, and a length field.
- One TCP connection per provider address, with many in-flight calls demultiplexed by `requestId`.
- Hessian serialization of the request and the response.
- JDK dynamic proxies. `DirectStub` is used for `direct://`. `DiscoverStub` is used for `discovery://`.
- `@FrpcClient("name")` injects the proxy configured by `fastrpc.clients.<name>.address`. `@FrpcService` exports an implementation.
- ZooKeeper registration and discovery, both keyed by `fastrpc.server.name`. Registration writes `/frpc/{name}/address`. Discovery reads `/frpc/{name}/addresses`. Those two suffixes differ, so a discovery client does not see addresses registered by `ZKRegistry`. The registry and discovery beans are created only when their address properties are set. A process can supply its own `Registry` bean instead.
- Round-robin load balancing. The load-balancer bean is created when `fastrpc.load-balance` is set. Discovery clients use it. Direct clients do not.
- Client timeout of 3 seconds. On timeout the client sends a cancel flag, and the server interrupts the in-flight business task.
- Each call is attempted 3 times. After the first failure the client waits 1 second. After the second it waits 2 seconds. The third failure is thrown. This covers connection failure, write failure, and timeout. A direct client throws a circuit-breaker rejection immediately, without retrying. A discovery client does not count a rejection as an attempt. It records the rejected address and selects another one. The attempt counter stays unchanged, so a string of rejections is not limited to 3. When the breakers of all published addresses have rejected the call, `CallNotPermittedException` is thrown. Business exceptions are returned as-is and are not retried.
- A client-side circuit breaker. `DirectStub` creates one breaker named by the host, so two ports on that host share it. `DiscoverStub` creates one breaker per `ip:port`. While closed, the window is time-based. The failure rate is evaluated after the configured minimum number of calls. Connection failure, write failure, and timeout count as failures. A business exception counts as a success. An open breaker stays open for the configured wait, then allows a limited number of calls in half-open.
- Idle detection and ping/pong heartbeats.
- A bounded business thread pool, separate from Netty I/O threads. A full queue rejects the call.
- A per-service token bucket on the provider.
- Protocol checks for magic, version, type, and flags before the call reaches user code.
- Spring Boot auto-configuration. The server socket is bound from a `SmartLifecycle` after `@FrpcService` beans are registered.

Not included yet, and reasonable to add later:

- More than one connection per address, and a shared event-loop group.
- An asynchronous or streaming API.
- An IDL and a cross-language codec such as Protobuf.
- TLS and authentication.
- Per-method timeouts, and retries that run only for idempotent calls.
- Graceful shutdown that leaves the registry first and waits for in-flight calls.
- Metrics and distributed tracing.
- Weights, groups, and versions in the registry.

## Requirements

- JDK 17
- Maven 3.6.3 or later
- ZooKeeper only when a process sets `fastrpc.registry.address` or `fastrpc.discovery.address`

Hessian 4.0.38 reflects into JDK internals. On JDK 17 the process needs `--add-opens`. `mvn -pl faster-rpc-example spring-boot:run` already passes `--add-opens java.base/java.lang=ALL-UNNAMED`. If you start the app from an IDE, set this environment variable on the run configuration:

```text
JAVA_TOOL_OPTIONS=--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.math=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
```

## Run the example

The example uses a direct client and a local `Registry` bean, so ZooKeeper is not required. The provider listens on `127.0.0.1:9527`, and the caller dials that same address.

From the repository root:

```shell
mvn -pl faster-rpc-example -am spring-boot:run
```

Tomcat listens on port 8080. Open:

```text
http://localhost:8080/hello?name=faster-rpc
```

A successful call returns `hello faster-rpc`. The HTTP handler calls `HelloService` through `@FrpcClient("hello")`. The provider is the `@FrpcService` implementation in the same process, reached over the Netty port.



## Use the starter

Install the modules locally:

```shell
mvn install
```

In an application that already uses Spring Boot:

```xml
<dependency>
    <groupId>com.srpc</groupId>
    <artifactId>faster-rpc-spring-boot-starter</artifactId>
    <version>1.0-SNAPSHOT</version>
</dependency>
```

Export a service:

```java
public interface HelloService {
    String hello(String name);
}

@FrpcService
public class HelloServiceImpl implements HelloService {
    @Override
    public String hello(String name) {
        return "hello " + name;
    }
}
```

Call it from another bean. The annotation value is the client name in configuration, not the Java interface name. The injected proxy is cached by the interface name alone. Two fields of the same interface reuse the first proxy, even when their `@FrpcClient` names differ. Two different interfaces get two proxies, because each proxy implements one interface.

```java
public class HelloConsumer {
    @FrpcClient("hello")
    private HelloService helloService;
}
```

Direct connection:

```yaml
fastrpc:
  server:
    enabled: false
  clients:
    hello:
      address: direct://127.0.0.1:9527
```

Discovery. The name after `discovery://` is the provider's `fastrpc.server.name`. The provider must set `fastrpc.registry.address`, and the caller must set `fastrpc.discovery.address` to the same ZooKeeper cluster. `ZKRegistry` and `ZkDiscovery` currently use different path suffixes, `/address` and `/addresses`, so this configuration does not connect them until those paths match.

```yaml
fastrpc:
  discovery:
    address: 127.0.0.1:2181
  load-balance: round-robin
  clients:
    hello:
      address: discovery://order-service
```

A provider needs `fastrpc.server.enabled=true` and a `Registry` bean. Setting `fastrpc.registry.address` creates the ZooKeeper registry. A direct-only provider can declare its own `Registry` bean instead. A process that only calls other services leaves the server disabled. The application must not component-scan `com.fastrpc`; the starter registers its own beans.

The caller and the provider must load the same interface class. The request carries that class name, and the provider looks up the implementation with it.

| Property | Default | Meaning |
| --- | --- | --- |
| `fastrpc.clients.<name>.address` | none | `direct://host:port` or `discovery://application-name` |
| `fastrpc.registry.address` | unset | ZooKeeper connect string. The registry bean is created only when this is set |
| `fastrpc.discovery.address` | unset | ZooKeeper connect string used by discovery clients |
| `fastrpc.load-balance` | unset | `round-robin`. The load-balancer bean is created only when this is set |
| `fastrpc.server.enabled` | `false` | Bind the Netty server and register the application |
| `fastrpc.server.name` | none | Application name stored in the registry and used by `discovery://` |
| `fastrpc.server.ip` | `localhost` | Address written to the registry and bound by the server |
| `fastrpc.server.port` | `9527` | Netty listen port |
| `fastrpc.server.worker-threads` | `4` | Netty worker threads |
| `fastrpc.server.handler-threads` | `16` | I/O handler threads |
| `fastrpc.server.service-threads` | `16` | Business pool size |
| `fastrpc.rate-limit.permits-per-second` | `100` | Token refill rate per service |
| `fastrpc.rate-limit.capacity` | `100` | Token bucket size per service |
| `fastrpc.circuit-breaker.failure-rate-threshold` | `50` | Failure percentage that opens a breaker |
| `fastrpc.circuit-breaker.sliding-window-size` | `100` | Closed-state window, in seconds |
| `fastrpc.circuit-breaker.minimum-number-of-calls` | `100` | Calls required before the failure rate is evaluated |
| `fastrpc.circuit-breaker.permitted-number-of-calls-in-half-open-state` | `10` | Probe calls allowed while half-open |
| `fastrpc.circuit-breaker.wait-duration-in-open-state` | `60` | Seconds an open breaker stays open |

## Modules

| Module | Role |
| --- | --- |
| `faster-rpc-core` | Protocol, Netty transport, registry, discovery, proxy, circuit breaker |
| `faster-rpc-spring-boot-autoconfigure` | Auto-configuration and `@ConfigurationProperties` |
| `faster-rpc-spring-boot-starter` | Dependency entry for applications |
| `faster-rpc-example` | Spring Boot provider, direct caller, and HTTP endpoint |
