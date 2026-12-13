package com.fastrpc.functions;

@FunctionalInterface
public interface CheckedSupplier<T> {
    T get() throws Throwable;
}
