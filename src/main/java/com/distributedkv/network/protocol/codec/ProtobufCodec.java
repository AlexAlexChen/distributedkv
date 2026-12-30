package com.distributedkv.network.protocol.codec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

import com.distributedkv.network.protocol.Message;

/**
 * Message codec used by the Netty client/server pipelines.
 *
 * The original implementation referenced generated protobuf classes
 * (MessageProto.* and nested RaftMessage/KVMessage types) for which no
 * .proto definitions exist anywhere in this repository, so it could never
 * compile. All protocol messages already implement {@link java.io.Serializable}
 * (see {@link Message}), so this codec uses Java serialization instead.
 * The class name is kept because NettyClient/NettyServer instantiate it
 * directly; the wire format is length-prefixed by the Netty pipeline
 * (LengthFieldPrepender/LengthFieldBasedFrameDecoder), so encode/decode
 * only handle the payload.
 */
public class ProtobufCodec implements MessageCodec {

    @Override
    public byte[] encode(Message message) throws IOException {
        if (message == null) {
            throw new IllegalArgumentException("Message cannot be null");
        }
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(message);
        }
        return baos.toByteArray();
    }

    @Override
    public Message decode(byte[] bytes) throws IOException {
        if (bytes == null || bytes.length == 0) {
            throw new IllegalArgumentException("Bytes cannot be null or empty");
        }
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            Object obj = ois.readObject();
            if (!(obj instanceof Message)) {
                throw new IOException("Decoded object is not a Message: "
                        + (obj == null ? "null" : obj.getClass().getName()));
            }
            return (Message) obj;
        } catch (ClassNotFoundException e) {
            throw new IOException("Unknown message class", e);
        }
    }

    @Override
    public String getContentType() {
        return "application/x-java-serialized-object";
    }
}
