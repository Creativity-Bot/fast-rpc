package com.fastrpc.protocol;

/**
 * A frame body that was already encoded by the calling thread, so the serializer only copies the bytes.
 */
public record EncodedFrame(byte[] bytes) implements Frame {
}
