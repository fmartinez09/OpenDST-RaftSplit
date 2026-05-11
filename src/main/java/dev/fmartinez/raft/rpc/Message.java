package dev.fmartinez.raft.rpc;

/**
 * Hito 1 message envelope: type + sender id + monotonic seq.
 * For Hito 2 onwards this will be replaced or wrapped by a sealed Raft RPC hierarchy.
 */
public record Message(byte type, String sender, int seq) {}
