package com.fastrpc.discovery.impl;

import com.fastrpc.discovery.ServiceDiscovery;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.discovery.v1.Endpoint;
import io.fabric8.kubernetes.api.model.discovery.v1.EndpointConditions;
import io.fabric8.kubernetes.api.model.discovery.v1.EndpointPort;
import io.fabric8.kubernetes.api.model.discovery.v1.EndpointSlice;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.fabric8.kubernetes.client.informers.ResourceEventHandler;
import io.fabric8.kubernetes.client.informers.SharedIndexInformer;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Resolves a headless Service the way a gRPC DNS resolver does.
 * {@code subscribeService} receives the Service name and starts a list-then-watch
 * of that Service and its EndpointSlices. Ready Pod IPs are cached locally.
 * A Service whose {@code clusterIP} is not {@code None} is ignored.
 * One TCP port is used as-is. When a Service exposes several TCP ports, the port
 * named {@code frpc} is the RPC port.
 */
@Slf4j
public class KubernetesDiscovery implements ServiceDiscovery {

    public static final String PORT_NAME = "frpc";
    static final String SERVICE_NAME_LABEL = "kubernetes.io/service-name";
    static final String HEADLESS_CLUSTER_IP = "None";
    private static final String NAMESPACE_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

    private final KubernetesClient client;
    private final String namespace;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Set<String> subscribed = ConcurrentHashMap.newKeySet();
    private final Map<String, List<InetSocketAddress>> addresses = new ConcurrentHashMap<>();
    private final Map<String, SharedIndexInformer<Service>> serviceInformers = new ConcurrentHashMap<>();
    private final Map<String, SharedIndexInformer<EndpointSlice>> sliceInformers = new ConcurrentHashMap<>();
    private final Object watchLock = new Object();
    private final Object refreshLock = new Object();

    public KubernetesDiscovery(String namespace) {
        this(new KubernetesClientBuilder().build(), namespace);
    }

    KubernetesDiscovery(KubernetesClient client, String namespace) {
        this.client = client;
        this.namespace = resolveNamespace(namespace);
    }

    @Override
    public void subscribeService(String serviceName) {
        if (!subscribed.add(serviceName)) {
            return;
        }
        watch(serviceName);
        refresh(serviceName);
    }

    @Override
    public List<InetSocketAddress> getAddresses(String serviceName) {
        return addresses.getOrDefault(serviceName, List.of());
    }

    @Override
    public void shutdown() {
        synchronized (watchLock) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            serviceInformers.values().forEach(KubernetesDiscovery::closeQuietly);
            sliceInformers.values().forEach(KubernetesDiscovery::closeQuietly);
            serviceInformers.clear();
            sliceInformers.clear();
            client.close();
        }
    }

    private void watch(String serviceName) {
        synchronized (watchLock) {
            if (closed.get()) {
                throw new IllegalStateException("kubernetes discovery is closed");
            }
            if (serviceInformers.containsKey(serviceName)) {
                return;
            }
            SharedIndexInformer<Service> services = null;
            SharedIndexInformer<EndpointSlice> slices = null;
            try {
                services = client.services()
                        .inNamespace(namespace)
                        .withName(serviceName)
                        .inform(refresher(serviceName));
                slices = client.discovery().v1().endpointSlices()
                        .inNamespace(namespace)
                        .withLabel(SERVICE_NAME_LABEL, serviceName)
                        .inform(refresher(serviceName));
                serviceInformers.put(serviceName, services);
                sliceInformers.put(serviceName, slices);
            } catch (RuntimeException e) {
                closeQuietly(services);
                closeQuietly(slices);
                throw e;
            }
        }
    }

    private <T> ResourceEventHandler<T> refresher(String serviceName) {
        return new ResourceEventHandler<>() {
            @Override
            public void onAdd(T obj) {
                refresh(serviceName);
            }

            @Override
            public void onUpdate(T oldObj, T newObj) {
                refresh(serviceName);
            }

            @Override
            public void onDelete(T obj, boolean deletedFinalStateUnknown) {
                refresh(serviceName);
            }
        };
    }

    private void refresh(String serviceName) {
        if (closed.get()) {
            return;
        }
        synchronized (refreshLock) {
            SharedIndexInformer<Service> services = serviceInformers.get(serviceName);
            SharedIndexInformer<EndpointSlice> slices = sliceInformers.get(serviceName);
            if (services == null || slices == null) {
                return;
            }
            try {
                Service service = services.getIndexer().list().stream().findFirst().orElse(null);
                addresses.put(serviceName, podAddresses(service, slices.getIndexer().list()));
            } catch (RuntimeException e) {
                log.error("kubernetes service watch update failed", e);
            }
        }
    }

    static List<InetSocketAddress> podAddresses(Service service, List<EndpointSlice> slices) {
        if (!isHeadless(service)) {
            return List.of();
        }
        String serviceName = metadataName(service.getMetadata());
        if (serviceName == null || slices == null) {
            return List.of();
        }
        List<InetSocketAddress> found = new ArrayList<>();
        for (EndpointSlice slice : slices) {
            if (slice == null || slice.getMetadata() == null || slice.getMetadata().getLabels() == null) {
                continue;
            }
            if (!serviceName.equals(slice.getMetadata().getLabels().get(SERVICE_NAME_LABEL))) {
                continue;
            }
            Integer port = rpcPort(slice);
            if (port == null) {
                continue;
            }
            for (Endpoint endpoint : emptyIfNull(slice.getEndpoints())) {
                if (!acceptingTraffic(endpoint)) {
                    continue;
                }
                for (String ip : emptyIfNull(endpoint.getAddresses())) {
                    if (ip != null && !ip.isBlank()) {
                        found.add(InetSocketAddress.createUnresolved(ip, port));
                    }
                }
            }
        }
        return found.stream()
                .distinct()
                .sorted(Comparator.comparing(InetSocketAddress::getHostString).thenComparingInt(InetSocketAddress::getPort))
                .toList();
    }

    private static Integer rpcPort(EndpointSlice slice) {
        List<EndpointPort> ports = slice.getPorts();
        if (ports == null || ports.isEmpty()) {
            return null;
        }
        Integer onlyTcpPort = null;
        int tcpPorts = 0;
        for (EndpointPort port : ports) {
            if (port == null || port.getPort() == null) {
                continue;
            }
            if (port.getProtocol() != null && !"TCP".equalsIgnoreCase(port.getProtocol())) {
                continue;
            }
            if (PORT_NAME.equals(port.getName())) {
                return port.getPort();
            }
            onlyTcpPort = port.getPort();
            tcpPorts++;
        }
        return tcpPorts == 1 ? onlyTcpPort : null;
    }

    private static boolean isHeadless(Service service) {
        return service != null
                && service.getSpec() != null
                && HEADLESS_CLUSTER_IP.equalsIgnoreCase(service.getSpec().getClusterIP());
    }

    private static boolean acceptingTraffic(Endpoint endpoint) {
        if (endpoint == null) {
            return false;
        }
        EndpointConditions conditions = endpoint.getConditions();
        if (conditions == null) {
            return true;
        }
        if (Boolean.TRUE.equals(conditions.getTerminating())) {
            return false;
        }
        if (conditions.getServing() != null) {
            return Boolean.TRUE.equals(conditions.getServing());
        }
        return !Boolean.FALSE.equals(conditions.getReady());
    }

    private static String resolveNamespace(String namespace) {
        if (namespace != null && !namespace.isBlank()) {
            return namespace;
        }
        Path path = Path.of(NAMESPACE_FILE);
        if (Files.isRegularFile(path)) {
            try {
                String inCluster = Files.readString(path).trim();
                if (!inCluster.isEmpty()) {
                    return inCluster;
                }
            } catch (IOException e) {
                log.warn("failed to read in-cluster namespace", e);
            }
        }
        return "default";
    }

    private static String metadataName(ObjectMeta metadata) {
        if (metadata == null || metadata.getName() == null || metadata.getName().isBlank()) {
            return null;
        }
        return metadata.getName();
    }

    private static <T> List<T> emptyIfNull(List<T> values) {
        return values == null ? List.of() : values;
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            log.warn("failed to close kubernetes watch", e);
        }
    }
}
