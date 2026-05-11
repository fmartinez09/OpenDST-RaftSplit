package dev.fmartinez.raft;

import com.pingidentity.opendst.sdk.Signals;
import dev.fmartinez.raft.rpc.Message;
import dev.fmartinez.raft.rpc.MessageType;
import dev.fmartinez.raft.transport.Peer;
import dev.fmartinez.raft.transport.Transport;

import java.util.ArrayList;
import java.util.List;

/**
 * Hito 1: each node opens a TCP transport to every peer and exchanges a few PING/PONG
 * messages to validate framing, bootstrap retry, and bidirectional flow under the
 * simulator's automatic fault injection.
 */
public final class RaftNode {

    private static final int PORT = 9000;
    /** How long to keep the message loop alive (virtual ms) before exiting cleanly. */
    private static final long SMOKE_DURATION_MS = 4_000;
    /** ms to wait between when Signals.ready() fires and when we send the first PING burst. */
    private static final long WARMUP_MS = 200;

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: RaftNode <nodeId> [id@host:port ...]");
            System.exit(1);
        }
        String nodeId = args[0];
        List<Peer> peers = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            peers.add(Peer.parse(args[i]));
        }

        log(nodeId, "booting, peers=" + peers.size());
        for (Peer p : peers) {
            log(nodeId, "peer " + p.id() + " @ " + p.host() + ":" + p.port());
        }

        Transport transport = new Transport(nodeId, PORT, peers);
        transport.start();

        Signals.ready();
        log(nodeId, "ready");

        // Give peers' acceptors a chance to bind before our writers start firing.
        // Their connect-retry loop covers the rest if this is too short.
        Thread.sleep(WARMUP_MS);

        // Hito 1 smoke: send one PING per peer; reply PONG to any PING received.
        int seq = 0;
        for (Peer p : peers) {
            Message ping = new Message(MessageType.PING, nodeId, seq++);
            transport.send(p.id(), ping);
            log(nodeId, "send PING to " + p.id() + " seq=" + ping.seq());
        }

        long deadline = System.currentTimeMillis() + SMOKE_DURATION_MS;
        while (System.currentTimeMillis() < deadline) {
            Message msg = transport.receive(500);
            if (msg == null) continue;
            switch (msg.type()) {
                case MessageType.PING -> {
                    log(nodeId, "recv PING from " + msg.sender() + " seq=" + msg.seq());
                    Message pong = new Message(MessageType.PONG, nodeId, msg.seq());
                    transport.send(msg.sender(), pong);
                }
                case MessageType.PONG -> {
                    log(nodeId, "recv PONG from " + msg.sender() + " seq=" + msg.seq());
                }
                default -> log(nodeId, "recv UNKNOWN type=" + msg.type() + " from " + msg.sender());
            }
        }

        log(nodeId, "exiting");
    }

    private static void log(String nodeId, String s) {
        System.out.println("[" + nodeId + " t=" + System.currentTimeMillis() + "] " + s);
    }
}
