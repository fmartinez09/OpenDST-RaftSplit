package dev.fmartinez.raft.rpc;

/**
 * Single-byte type tag carried at the head of each wire message.
 * Hito 1 only needs PING/PONG; Hito 2 adds RequestVote/AppendEntries.
 */
public final class MessageType {
    public static final byte PING = 1;
    public static final byte PONG = 2;

    private MessageType() {}

    public static String name(byte t) {
        return switch (t) {
            case PING -> "PING";
            case PONG -> "PONG";
            default -> "UNKNOWN(" + t + ")";
        };
    }
}
