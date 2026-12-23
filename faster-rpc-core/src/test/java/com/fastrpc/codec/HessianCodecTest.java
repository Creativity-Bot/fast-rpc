package com.fastrpc.codec;

import com.fastrpc.codec.impl.HessianCodec;
import com.fastrpc.protocol.DataFrame;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class HessianCodecTest {
    private final ClassLoader original = Thread.currentThread().getContextClassLoader();

    @AfterEach
    void restore() {
        Thread.currentThread().setContextClassLoader(original);
    }

    @Test
    void decodesWhateverTheContextClassLoaderIs() throws Exception {
        HessianCodec<DataFrame> codec = new HessianCodec<>();
        byte[] bytes = codec.encode(new DataFrame(Codec.class, "echo", new Class<?>[]{String.class}, new Object[]{"a"}));
        // none, one that sees only the JDK, and the usual one
        for (ClassLoader loader : new ClassLoader[]{null, ClassLoader.getPlatformClassLoader(), original}) {
            Thread.currentThread().setContextClassLoader(loader);
            DataFrame decoded = codec.decode(bytes);
            assertEquals(Codec.class, decoded.getServiceInterface());
            assertEquals("a", decoded.getArgs()[0]);
        }
    }
}
