package dev.fmartinez.raft.rpc;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Binary serialization with a length-prefixed framing on top of {@link DataInputStream} /
 * {@link DataOutputStream}. The framing is applied by the caller (Transport) — this class
 * only encodes/decodes the inner payload.
 *
 * Frame on the wire:
 *   [int totalLen]          // bytes that follow
 *   [byte type]
 *   [UTF sender]            // 2-byte length + utf-8 bytes (DataOutput#writeUTF)
 *   [int seq]
 */
public final class Wire {
    private Wire() {}

    public static byte[] encode(Message msg) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeByte(msg.type());
            dos.writeUTF(msg.sender());
            dos.writeInt(msg.seq());
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            // ByteArrayOutputStream never throws; rewrap defensively.
            throw new RuntimeException("encode failed", e);
        }
    }

    public static Message decode(byte[] payload) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(payload));
            byte type = dis.readByte();
            String sender = dis.readUTF();
            int seq = dis.readInt();
            return new Message(type, sender, seq);
        } catch (IOException e) {
            throw new RuntimeException("decode failed", e);
        }
    }
}
