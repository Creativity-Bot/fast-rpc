package com.fastrpc.autoconfigure;

import com.fastrpc.annotation.FrpcClient;
import com.fastrpc.circuitbreaker.config.CircuitBreakerConfig;
import com.fastrpc.discovery.ServiceDiscovery;
import com.fastrpc.loadbalancer.LoadBalancer;
import com.fastrpc.proxy.JDKDirectStub;
import com.fastrpc.proxy.JDKDiscoverStub;
import com.fastrpc.transport.Transport;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;

public class FrpcClientBeanPostProcessor implements BeanPostProcessor {

    private static final String DNS_SCHEME = "dns://";
    private static final String DISCOVERY_SCHEME = "discovery://";

    private final ServiceDiscovery discovery;
    private final Transport transport;
    private final LoadBalancer loadBalancer;
    private final CircuitBreakerConfig circuitBreakerConfig;
    private final Map<String, Object> jdkProxyMap = new HashMap<>();
    private final FrpcProperties properties;

    public FrpcClientBeanPostProcessor(Transport transport, ServiceDiscovery discovery, LoadBalancer loadBalancer,
                                       CircuitBreakerConfig circuitBreakerConfig, FrpcProperties properties) {
        this.transport = transport;
        this.discovery = discovery;
        this.loadBalancer = loadBalancer;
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

                String interfaceName = fieldType.getName();

                Object proxy = jdkProxyMap.computeIfAbsent(interfaceName, (k) -> {
                    Object p = null;
                    if (client.getAddress().regionMatches(true, 0, DNS_SCHEME, 0, DNS_SCHEME.length())) {
                        String endpoint = client.getAddress().substring(DNS_SCHEME.length());
                        int portSeparator = endpoint.lastIndexOf(':');
                        if (portSeparator <= 0 || portSeparator == endpoint.length() - 1) {
                            throw new BeanCreationException(beanName, "dns address requires host:port");
                        }
                        String host = endpoint.substring(0, portSeparator);
                        int port = Integer.parseInt(endpoint.substring(portSeparator + 1));
                        p = new JDKDirectStub(fieldType, host, port, transport, circuitBreakerConfig).createProxy();
                    } else if (client.getAddress().regionMatches(true, 0, DISCOVERY_SCHEME, 0, DISCOVERY_SCHEME.length())) {
                        String serviceName = client.getAddress().substring(DISCOVERY_SCHEME.length());
                        discovery.subscribeService(serviceName);
                        p = new JDKDiscoverStub(fieldType, serviceName, loadBalancer, discovery, transport, circuitBreakerConfig).createProxy();
                    }
                    return p;
                });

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
}
