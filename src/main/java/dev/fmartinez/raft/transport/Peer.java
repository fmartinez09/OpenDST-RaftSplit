package dev.fmartinez.raft.transport;

/**
 * Identity + endpoint of a peer node. Parsed from CLI arg "id@host:port".
 */
public record Peer(String id, String host, int port) {

    public static Peer parse(String spec) {
        int at = spec.indexOf('@');
        int colon = at < 0 ? -1 : spec.indexOf(':', at + 1);
        if (at < 0 || colon < 0) {
            throw new IllegalArgumentException("expected id@host:port, got: " + spec);
        }
        String id = spec.substring(0, at);
        String host = spec.substring(at + 1, colon);
        int port = Integer.parseInt(spec.substring(colon + 1));
        return new Peer(id, host, port);
    }
}
