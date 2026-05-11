package dev.fmartinez.raft.transport;

import dev.fmartinez.raft.rpc.Message;
import dev.fmartinez.raft.rpc.MessageType;
import dev.fmartinez.raft.rpc.Wire;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Per-node TCP transport.
 *
 * Topology: n*(n-1) directed connections. Each node:
 *   - opens an outbound socket to every peer (writer thread drains a per-peer queue)
 *   - accepts inbound sockets (one reader thread per accepted socket → single inbound queue)
 *
 * No NIO (KNOWN_GAPS: only blocking java.net.Socket / ServerSocket are virtualized).
 * No concurrent-collection cleverness: outbound queues are LinkedBlockingQueue (inevitable
 * for thread handoff), peer-queue map is built once at construction and only read after.
 */
public final class Transport {
    private final String nodeId;
    private final int port;
    private final List<Peer> peers;
    private final BlockingQueue<Message> inbound = new LinkedBlockingQueue<>();
    private final Map<String, BlockingQueue<Message>> outboundByPeer = new HashMap<>();

    /** ms between connect retries when a peer is not yet reachable. */
    private static final int CONNECT_RETRY_MS = 50;
    /** ms socket-level connect timeout per attempt. */
    private static final int CONNECT_TIMEOUT_MS = 1000;

    public Transport(String nodeId, int port, List<Peer> peers) {
        this.nodeId = nodeId;
        this.port = port;
        this.peers = peers;
        for (Peer p : peers) {
            outboundByPeer.put(p.id(), new LinkedBlockingQueue<>());
        }
    }

    /**
     * Spawns the acceptor + one writer thread per peer. Returns immediately;
     * connections may not be established yet. Messages enqueued before a peer
     * is reachable are buffered in the queue and sent once connected.
     */
    public void start() {
        Thread acceptor = new Thread(this::acceptLoop, "accept-" + nodeId);
        acceptor.setDaemon(true);
        acceptor.start();

        for (Peer p : peers) {
            BlockingQueue<Message> q = outboundByPeer.get(p.id());
            Thread writer = new Thread(() -> outboundLoop(p, q), "out-" + nodeId + "->" + p.id());
            writer.setDaemon(true);
            writer.start();
        }
    }

    /** Enqueue a message for a specific peer. Non-blocking. */
    public void send(String peerId, Message msg) {
        BlockingQueue<Message> q = outboundByPeer.get(peerId);
        if (q == null) {
            throw new IllegalArgumentException("unknown peer: " + peerId);
        }
        q.add(msg);
    }

    /** Blocking dequeue from the inbound queue. */
    public Message receive() throws InterruptedException {
        return inbound.take();
    }

    /** Bounded-wait dequeue. Returns null on timeout. */
    public Message receive(long timeoutMs) throws InterruptedException {
        return inbound.poll(timeoutMs, TimeUnit.MILLISECONDS);
    }

    // ---- internals ----

    private void acceptLoop() {
        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress(port));
            log("listening on :" + port);
            while (!Thread.currentThread().isInterrupted()) {
                Socket sock = server.accept();
                Thread reader = new Thread(() -> readerLoop(sock), "in-" + nodeId);
                reader.setDaemon(true);
                reader.start();
            }
        } catch (IOException e) {
            log("acceptor died: " + e.getMessage());
        }
    }

    private void readerLoop(Socket sock) {
        String remote = sock.getInetAddress() + ":" + sock.getPort();
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(sock.getInputStream()))) {
            while (!Thread.currentThread().isInterrupted()) {
                int len = in.readInt();
                if (len < 0 || len > (1 << 20)) {
                    log("reader from " + remote + " bad len=" + len + ", closing");
                    return;
                }
                byte[] payload = in.readNBytes(len);
                if (payload.length != len) {
                    log("reader from " + remote + " short read " + payload.length + "/" + len);
                    return;
                }
                Message msg = Wire.decode(payload);
                inbound.put(msg);
            }
        } catch (EOFException e) {
            log("reader from " + remote + " EOF");
        } catch (IOException e) {
            log("reader from " + remote + " error: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            try { sock.close(); } catch (IOException ignored) {}
        }
    }

    private void outboundLoop(Peer peer, BlockingQueue<Message> q) {
        Socket sock = null;
        DataOutputStream out = null;
        while (!Thread.currentThread().isInterrupted()) {
            // (Re)connect with retry.
            while (sock == null && !Thread.currentThread().isInterrupted()) {
                try {
                    Socket s = new Socket();
                    s.connect(new InetSocketAddress(peer.host(), peer.port()), CONNECT_TIMEOUT_MS);
                    sock = s;
                    out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
                    log("connected to " + peer.id() + " @ " + peer.host() + ":" + peer.port());
                } catch (IOException e) {
                    try {
                        Thread.sleep(CONNECT_RETRY_MS);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
            // Drain a message and write it.
            Message msg;
            try {
                msg = q.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            try {
                byte[] payload = Wire.encode(msg);
                out.writeInt(payload.length);
                out.write(payload);
                out.flush();
            } catch (IOException e) {
                log("write " + MessageType.name(msg.type()) + " to " + peer.id() +
                        " failed (" + e.getMessage() + "), reconnecting");
                try { sock.close(); } catch (IOException ignored) {}
                sock = null;
                out = null;
                // The message in flight is dropped. Higher layers (heartbeats / retries)
                // will re-establish state.
            }
        }
    }

    private void log(String s) {
        System.out.println("[" + nodeId + " t=" + System.currentTimeMillis() + "] " + s);
    }
}
