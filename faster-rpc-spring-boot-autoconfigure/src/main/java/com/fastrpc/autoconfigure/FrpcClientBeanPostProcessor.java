package com.fastrpc.autoconfigure;

import com.fastrpc.annotation.FrpcClient;
import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.client.ClientChannel;
import com.fastrpc.discovery.AddressResolver;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.discovery.impl.DirectAddressResolver;
import com.fastrpc.discovery.impl.DiscoveryAddressResolver;
import com.fastrpc.loadbalancer.LoadBalancer;
import com.fastrpc.proxy.RpcStub;
import com.fastrpc.transport.Transport;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;

public class FrpcClientBeanPostProcessor implements BeanPostProcessor, DisposableBean {

    private static final String DIRECT_SCHEME = "direct://";
    private static final String DISCOVERY_SCHEME = "discovery://";

    private final ServiceDiscovery discovery;
    private final Transport transport;
    private final LoadBalancer.Factory loadBalancerFactory;
    private final CircuitBreakerConfig circuitBreakerConfig;
    private final Map<String, ClientChannel> channels = new HashMap<>();
    private final Map<String, Object> jdkProxyMap = new HashMap<>();
    private final FrpcProperties properties;

    public FrpcClientBeanPostProcessor(Transport transport, ServiceDiscovery discovery, LoadBalancer.Factory loadBalancerFactory,
                                       CircuitBreakerConfig circuitBreakerConfig, FrpcProperties properties) {
        this.transport = transport;
        this.discovery = discovery;
        this.loadBalancerFactory = loadBalancerFactory;
        this.circuitBreakerConfig = circuitBreakerConfig;
        this.properties = properties;
    }

    @Override
    public Object postProcessBeforeInitialization(Object bean, String beanName) throws BeansException {
        Class<?> type = ClassUtils.getUserClass(bean);
        while (type != null && type != Object.class) {
            for (Field field : type.getDeclaredFields()) {
                FrpcClient frpcClient = field.getAnnotation(FrpcClient.class);
                if (frpcClient == null) {
                    continue;
                }
                Class<?> fieldType = field.getType();
                if (!fieldType.isInterface()) {
                    throw new BeanCreationException(beanName, fieldType.getName() + " must be an interface");
                }
                FrpcProperties.Client client = properties.getClients().get(frpcClient.value());
                if (client == null || client.getAddress() == null || client.getAddress().isBlank()) {
                    throw new BeanCreationException(beanName, "missing fastrpc.clients." + frpcClient.value() + ".address");
                }

                // the same interface may be used by several clients with different addresses
                String proxyKey = frpcClient.value() + "#" + fieldType.getName();

                Object proxy = jdkProxyMap.get(proxyKey);
                if (proxy == null) {
                    // the interfaces of one client share its connections
                    ClientChannel channel = channels.get(frpcClient.value());
                    if (channel == null) {
                        channel = createChannel(beanName, frpcClient.value(), client.getAddress());
                        channels.put(frpcClient.value(), channel);
                    }
                    proxy = new RpcStub(fieldType, channel).createProxy();
                    jdkProxyMap.put(proxyKey, proxy);
                }

                ReflectionUtils.makeAccessible(field);
                try {
                    field.set(bean, proxy);
                } catch (IllegalAccessException e) {
                    throw new BeanCreationException(beanName, "failed to inject " + field.getName(), e);
                }
            }
            type = type.getSuperclass();
        }
        return bean;
    }

    private ClientChannel createChannel(String beanName, String clientName, String address) {
        if (address.regionMatches(true, 0, DIRECT_SCHEME, 0, DIRECT_SCHEME.length())) {
            String endpoint = address.substring(DIRECT_SCHEME.length());
            int portSeparator = endpoint.lastIndexOf(':');
            if (portSeparator <= 0 || portSeparator == endpoint.length() - 1) {
                throw new BeanCreationException(beanName, "address requires host:port");
            }
            String host = endpoint.substring(0, portSeparator);
            int port = Integer.parseInt(endpoint.substring(portSeparator + 1));
            return createChannel(clientName, new DirectAddressResolver(host, port));
        }
        if (address.regionMatches(true, 0, DISCOVERY_SCHEME, 0, DISCOVERY_SCHEME.length())) {
            if (discovery == null) {
                throw new BeanCreationException(beanName, address + " requires fastrpc.discovery.address");
            }
            String serviceName = address.substring(DISCOVERY_SCHEME.length());
            ClientChannel channel = createChannel(clientName, new DiscoveryAddressResolver(discovery, serviceName));
            // subscribe now, so that an unreachable registry fails the startup and not the first call
            channel.start();
            return channel;
        }
        throw new BeanCreationException(beanName, "unsupported address: " + address);
    }

    private ClientChannel createChannel(String clientName, AddressResolver resolver) {
        return new ClientChannel(clientName, resolver, loadBalancerFactory, transport, circuitBreakerConfig);
    }

    @Override
    public void destroy() {
        channels.values().forEach(ClientChannel::close);
    }
}
