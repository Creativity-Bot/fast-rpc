# Faster RPC

Faster RPC is a small Java RPC framework. A call on a local interface is sent over one Netty connection, matched by request id, and invoked on the provider by reflection. A Spring Boot starter wires the client proxy and, when enabled, the server.

A client reaches a provider in one of two ways:

- `direct://host:port` opens a connection to that address. On Kubernetes, a Service DNS name resolves to the Service ClusterIP.
- `discovery://application-name` follows the address list published for that application name, and spreads the calls over the connected nodes.

The example application is both a provider and a caller. It exposes `GET /hello` on Tomcat, then calls the same service through a direct client.

## What it does

- Custom binary frames: magic number, version, message type, flags, and a length field.
- One TCP connection per client name and provider address, with many in-flight calls demultiplexed by `requestId`. All client connections share one set of event loops.
- A client channel per client name, modelled on gRPC. An address resolver supplies the addresses, a load balancer keeps a connection to each of them, and a picker chooses a ready connection for each call. Calls read the current picker without a lock. All state changes run one at a time in a `SyncContext`.
- A connection state machine per address: `IDLE`, `CONNECTING`, `READY`, `TRANSIENT_FAILURE`, `SHUTDOWN`. A lost connection is reopened in the background, with a backoff of about 200 ms that doubles up to 3 seconds. A connection that closes within a second of opening also backs off. A call that finds nothing ready waits for a connection for up to 3 seconds, and at most 1000 calls wait at a time. When every address is in backoff, the attempt fails at once with `ConnectException`.
- Nodes that join receive calls once they are connected. Nodes that leave get no new calls, and their connection closes after 5 seconds, so that calls in flight can finish. An empty address list is ignored while nodes are known.
- Hessian serialization of the request and the response. The request is encoded on the calling thread.
- JDK dynamic proxies. `RpcStub` encodes the request, picks a connection, and retries, for both kinds of address.
- `@FrpcClient("name")` injects the proxy configured by `fastrpc.clients.<name>.address`. `@FrpcService` exports an implementation.
- ZooKeeper registration and discovery, both keyed by `fastrpc.server.name`, under `/frpc/{name}/address`. A client may start before the first provider has registered. The registry and discovery beans are created only when their address properties are set. A process can supply its own `Registry` or `ServiceDiscovery` bean instead.
- Round-robin load balancing over the ready connections. It is the default. A process can supply its own `LoadBalancer.Factory` bean.
- Client timeout of 3 seconds. On timeout the client sends a cancel flag, and the server interrupts the in-flight business task.
- Each call is attempted 3 times, and the third failure is thrown. This covers connection failure, write failure, a connection closed during the call, and timeout. After a failed attempt the client moves to a ready node that has not failed yet without waiting. When there is none, it backs off (1 second, then 2) and tries all of them again. A request that cannot be serialized fails at once with `SerializationException`: it is not retried and the circuit breaker ignores it. Business exceptions are returned as-is and are not retried.
- A client-side circuit breaker per client name and address. The picker skips a node whose breaker is open. When the breakers of all ready nodes are open, the call fails at once with `CallNotPermittedException`. While closed, the window is time-based. The failure rate is evaluated after the configured minimum number of calls. Write failure, a connection closed during the call, and timeout count as failures. A failed connection attempt does not count, because the connection state already covers it. A business exception counts as a success. An open breaker stays open for the configured wait, then allows a limited number of calls in half-open.
- Idle detection and ping/pong heartbeats.
- A bounded business thread pool, separate from Netty I/O threads. A full queue rejects the call.
- A per-service token bucket on the provider.
- Protocol checks for magic, version, type, and flags before the call reaches user code.
- Spring Boot auto-configuration. The server socket is bound from a `SmartLifecycle` after `@FrpcService` beans are registered.

Not included yet, and reasonable to add later:

- More than one connection per address.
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

Call it from another bean. The annotation value is the client name in configuration, not the Java interface name. The injected proxy is cached by the client name and the interface together. Two fields with the same name and interface share one proxy. Different interfaces under one client name share its connections and circuit breakers. The same interface under two client names gets two proxies, each with its own address and connections.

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

Discovery. The name after `discovery://` is the provider's `fastrpc.server.name`. The provider must set `fastrpc.registry.address`, and the caller must set `fastrpc.discovery.address` to the same ZooKeeper cluster. The client subscribes when the bean is injected, so an unreachable ZooKeeper fails the startup.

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
| `fastrpc.load-balance` | `round-robin` | The only supported value. Any other value fails the startup |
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
