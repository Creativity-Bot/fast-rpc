package com.fastrpc.codec.impl;

import com.caucho.hessian.io.Hessian2Input;
import com.caucho.hessian.io.Hessian2Output;
import com.caucho.hessian.io.SerializerFactory;
import com.fastrpc.codec.Codec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;

public class HessianCodec<T> implements Codec<T> {
    private static final ClassLoader OWN_LOADER = HessianCodec.class.getClassLoader();
    private static final SerializerFactory OWN_FACTORY = new SerializerFactory(OWN_LOADER);

    @Override
    public byte[] encode(T target) throws Exception{
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        Hessian2Output hessian2Output = new Hessian2Output(outputStream);
        hessian2Output.writeObject(target);
        hessian2Output.flush();
        return outputStream.toByteArray();
    }

    @Override
    public T decode(byte[] target) throws Exception {
        ByteArrayInputStream inputStream = new ByteArrayInputStream(target);
        Hessian2Input hessian2Input = new Hessian2Input(inputStream);
        if (!contextLoaderIsUsable()) {
            hessian2Input.setSerializerFactory(OWN_FACTORY);
        }
        return (T) hessian2Input.readObject();
    }

    /**
     * Hessian looks classes up in the context class loader. A shared Netty thread inherits it from whichever thread
     * happened to start it, so it may be null, or one that cannot see the application.
     */
    private static boolean contextLoaderIsUsable() {
        ClassLoader context = Thread.currentThread().getContextClassLoader();
        if (context == OWN_LOADER) {
            return true;
        }
        if (context == null) {
            return false;
        }
        try {
            return context.loadClass(HessianCodec.class.getName()) != null;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }
}
