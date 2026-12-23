package com.fastrpc.autoconfigure;

import com.fastrpc.annotation.FrpcClient;
import com.fastrpc.annotation.FrpcService;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.registry.Registry;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

public class FrpcAutoConfigurationEndToEndTest {

    private static final String SERVICE_NAME = "order-service";

    @Test
    void discoveryClientRoundRobinsAcrossAutoConfiguredServers() throws Exception {
        AddressBook book = new AddressBook();
        int firstPort = freePort();
        int secondPort = freePort();
        AnnotationConfigApplicationContext first = server(book, firstPort, "first");
        AnnotationConfigApplicationContext second = server(book, secondPort, "second");
        AnnotationConfigApplicationContext client = start(Map.of(
                "fastrpc.server.enabled", "false",
                "fastrpc.clients.hello.address", "discovery://" + SERVICE_NAME));
        try {
            awaitRegistered(book, firstPort);
            awaitRegistered(book, secondPort);
            client.registerBean(ServiceDiscovery.class, () -> book);
            client.registerBean(HelloClient.class);
            client.refresh();

            HelloClient helloClient = client.getBean(HelloClient.class);
            // the first calls go to whichever server connects first
            Set<String> answers = new HashSet<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (answers.size() < 2 && System.nanoTime() < deadline) {
                answers.add(helloClient.hello("rpc"));
            }
            assertEquals(Set.of("first:rpc", "second:rpc"), answers);
            // from here on the calls alternate
            String one = helloClient.hello("rpc");
            assertNotEquals(one, helloClient.hello("rpc"));
            assertEquals(one, helloClient.hello("rpc"));
        } finally {
            client.close();
            second.close();
            first.close();
        }
    }

    @Test
    void sameInterfaceUnderTwoClientNamesUsesBothAddresses() throws Exception {
        AddressBook book = new AddressBook();
        int firstPort = freePort();
        int secondPort = freePort();
        AnnotationConfigApplicationContext first = server(book, firstPort, "first");
        AnnotationConfigApplicationContext second = server(book, secondPort, "second");
        AnnotationConfigApplicationContext client = start(Map.of(
                "fastrpc.server.enabled", "false",
                "fastrpc.clients.one.address", "direct://127.0.0.1:" + firstPort,
                "fastrpc.clients.two.address", "direct://127.0.0.1:" + secondPort));
        try {
            awaitRegistered(book, firstPort);
            awaitRegistered(book, secondPort);
            client.registerBean(TwoClients.class);
            client.refresh();

            TwoClients clients = client.getBean(TwoClients.class);
            assertEquals("first:rpc", clients.one.hello("rpc"));
            assertEquals("second:rpc", clients.two.hello("rpc"));
        } finally {
            client.close();
            second.close();
            first.close();
        }
    }

    private static AnnotationConfigApplicationContext server(AddressBook book, int port, String tag) {
        AnnotationConfigApplicationContext context = start(Map.of(
                "fastrpc.server.enabled", "true",
                "fastrpc.server.ip", "127.0.0.1",
                "fastrpc.server.port", Integer.toString(port),
                "fastrpc.server.name", SERVICE_NAME));
        context.registerBean(Registry.class, () -> book);
        context.registerBean(TaggedHello.class, () -> new TaggedHello(tag));
        context.refresh();
        return context;
    }

    private static AnnotationConfigApplicationContext start(Map<String, String> properties) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", new LinkedHashMap<>(properties)));
        context.register(FrpcAutoConfiguration.class);
        return context;
    }

    private static void awaitRegistered(AddressBook book, int port) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            boolean published = book.getAddresses(SERVICE_NAME).stream().anyMatch(address -> address.getPort() == port);
            if (published && reachable(port)) {
                return;
            }
            Thread.sleep(30);
        }
        throw new IllegalStateException("server " + port + " was not published");
    }

    private static boolean reachable(int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    static class HelloClient {
        @FrpcClient("hello")
        private HelloService helloService;

        String hello(String name) {
            return helloService.hello(name);
        }
    }

    static class TwoClients {
        @FrpcClient("one")
        private HelloService one;

        @FrpcClient("two")
        private HelloService two;
    }

    public interface HelloService {
        String hello(String name);
    }

    @FrpcService
    static class TaggedHello implements HelloService {
        private final String tag;

        TaggedHello(String tag) {
            this.tag = tag;
        }

        @Override
        public String hello(String name) {
            return tag + ":" + name;
        }
    }

    static final class AddressBook implements Registry, ServiceDiscovery {
        private final Map<String, CopyOnWriteArrayList<InetSocketAddress>> addresses = new ConcurrentHashMap<>();

        @Override
        public void registerService(String applicationName, InetSocketAddress hostAndPort) {
            addresses.computeIfAbsent(applicationName, key -> new CopyOnWriteArrayList<>()).add(hostAndPort);
        }

        @Override
        public void subscribeService(String serviceName, Consumer<List<InetSocketAddress>> listener) {
            listener.accept(getAddresses(serviceName));
        }

        public List<InetSocketAddress> getAddresses(String serviceName) {
            CopyOnWriteArrayList<InetSocketAddress> published = addresses.get(serviceName);
            return published == null ? List.of() : List.copyOf(published);
        }

        @Override
        public void shutdown() {
        }
    }
}
