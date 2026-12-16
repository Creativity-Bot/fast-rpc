package com.fastrpc.discovery.impl;

import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.discovery.v1.EndpointSlice;
import io.fabric8.kubernetes.api.model.discovery.v1.EndpointSliceBuilder;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KubernetesDiscoveryTest {

    @Test
    void collectsReadyPodAddressesForTheHeadlessService() {
        List<InetSocketAddress> addresses = KubernetesDiscovery.podAddresses(
                service("hello"),
                List.of(slice("hello", "10.0.0.2", true, 9527), slice("hello", "10.0.0.1", true, 9527)));

        assertEquals(List.of(address("10.0.0.1", 9527), address("10.0.0.2", 9527)), addresses);
    }

    @Test
    void skipsEndpointsThatAreNotAcceptingTraffic() {
        EndpointSlice ready = new EndpointSliceBuilder()
                .withNewMetadata().withName("hello-ready").addToLabels(KubernetesDiscovery.SERVICE_NAME_LABEL, "hello").endMetadata()
                .withAddressType("IPv4")
                .addNewPort().withName(KubernetesDiscovery.PORT_NAME).withPort(9527).withProtocol("TCP").endPort()
                .addNewEndpoint().withAddresses("10.0.0.1").withNewConditions().withReady(true).endConditions().endEndpoint()
                .addNewEndpoint().withAddresses("10.0.0.2").withNewConditions().withReady(false).endConditions().endEndpoint()
                .addNewEndpoint().withAddresses("10.0.0.3").withNewConditions().withReady(true).withTerminating(true).endConditions().endEndpoint()
                .addNewEndpoint().withAddresses("10.0.0.4").withNewConditions().withReady(false).withServing(true).endConditions().endEndpoint()
                .build();

        assertEquals(List.of(address("10.0.0.1", 9527), address("10.0.0.4", 9527)),
                KubernetesDiscovery.podAddresses(service("hello"), List.of(ready)));
    }

    @Test
    void usesTheOnlyTcpPortWhenThePortIsNotNamed() {
        EndpointSlice slice = new EndpointSliceBuilder()
                .withNewMetadata().withName("hello").addToLabels(KubernetesDiscovery.SERVICE_NAME_LABEL, "hello").endMetadata()
                .withAddressType("IPv4")
                .addNewPort().withPort(9527).withProtocol("TCP").endPort()
                .addNewEndpoint().withAddresses("10.0.0.1").withNewConditions().withReady(true).endConditions().endEndpoint()
                .build();

        assertEquals(List.of(address("10.0.0.1", 9527)),
                KubernetesDiscovery.podAddresses(service("hello"), List.of(slice)));
    }

    @Test
    void ignoresASliceThatDoesNotIdentifyTheRpcPort() {
        EndpointSlice slice = new EndpointSliceBuilder()
                .withNewMetadata().withName("hello").addToLabels(KubernetesDiscovery.SERVICE_NAME_LABEL, "hello").endMetadata()
                .withAddressType("IPv4")
                .addNewPort().withName("http").withPort(80).withProtocol("TCP").endPort()
                .addNewPort().withName("metrics").withPort(9090).withProtocol("TCP").endPort()
                .addNewEndpoint().withAddresses("10.0.0.1").withNewConditions().withReady(true).endConditions().endEndpoint()
                .build();

        assertTrue(KubernetesDiscovery.podAddresses(service("hello"), List.of(slice)).isEmpty());
    }

    @Test
    void ignoresAClusterIpService() {
        Service clusterIp = new ServiceBuilder()
                .withNewMetadata().withName("hello").endMetadata()
                .withNewSpec().withClusterIP("10.96.0.10").endSpec()
                .build();

        assertTrue(KubernetesDiscovery.podAddresses(clusterIp, List.of(slice("hello", "10.0.0.1", true, 9527))).isEmpty());
    }

    @Test
    void ignoresSlicesBelongingToAnotherService() {
        assertTrue(KubernetesDiscovery.podAddresses(service("hello"),
                List.of(slice("order", "10.0.1.1", true, 9530))).isEmpty());
    }

    private static Service service(String name) {
        return new ServiceBuilder()
                .withNewMetadata().withName(name).endMetadata()
                .withNewSpec().withClusterIP(KubernetesDiscovery.HEADLESS_CLUSTER_IP).endSpec()
                .build();
    }

    private static EndpointSlice slice(String serviceName, String ip, boolean ready, int port) {
        return new EndpointSliceBuilder()
                .withNewMetadata().withName(serviceName + "-" + ip).addToLabels(KubernetesDiscovery.SERVICE_NAME_LABEL, serviceName).endMetadata()
                .withAddressType("IPv4")
                .addNewPort().withName(KubernetesDiscovery.PORT_NAME).withPort(port).withProtocol("TCP").endPort()
                .addNewEndpoint().withAddresses(ip).withNewConditions().withReady(ready).endConditions().endEndpoint()
                .build();
    }

    private static InetSocketAddress address(String ip, int port) {
        return InetSocketAddress.createUnresolved(ip, port);
    }
}
