# Design and research

Ackferry is for developers who need to inspect and reproduce UDP failure modes before adapting a data-transfer design. Its working example transfers files over a single connection, with independently ordered logical streams. The same protocol state machines run over a UDP socket and a deterministic virtual clock. A broken transfer can be reproduced by setting an impairment profile, without consuming a particular network or relying on signal timing.

QUIC offers secure, flow-controlled streams over UDP and is the appropriate comparison for a general-purpose deployment. KCP provides a reliable UDP stream and a different set of performance trade-offs. Ackferry's goal is visibility into a small protocol: a fixed selective acknowledgement window, separate flow and congestion limits, and controllable packet loss. Within the owner's repository inventory, Spark Buoy coordinates rollback game state over HTTP, while Logmantle replicates logs over gRPC. Neither exposes an independently usable UDP byte transport or a datagram impairment lab.

- The [UDP usage guidelines](https://www.rfc-editor.org/rfc/rfc8085.html) describe congestion and fairness responsibilities, message sizing and the hazards of retransmission under loss.
- [RFC 6298](https://www.rfc-editor.org/rfc/rfc6298.html) defines a smoothed RTT estimator with variance, excludes ambiguous retransmission samples and backs off the timer after loss. This protocol uses shorter timer bounds for controlled experiments.
- [RFC 9000](https://www.rfc-editor.org/rfc/rfc9000.html) describes distinct stream and connection limits. Here flow-control credit advances after ordered data reaches the application writer.
- [RFC 9002](https://www.rfc-editor.org/rfc/rfc9002.html) describes a congestion window, slow start, recovery epochs and additive increase. Ackferry uses a packet-count window and timer-only loss detection. Its pacing and timeout policy are part of its own protocol.
- [kcp-go](https://github.com/xtaci/kcp-go) puts fixed-window reliable UDP into practice with a distinct wire protocol and its own forward error correction and encryption options.

## Acceptance criteria

A duplex socket carries application bytes in one direction and control datagrams in both directions. One connection can carry up to eight streams, with independent delivery order. After opening a session, each stream uses nonwrapping chunk sequence numbers with a fixed receive window. Acknowledgements expose a cumulative cursor and selective receipt bits. Byte equality is checked against an application SHA-256 digest in the final ordered frame. The delivery callback is invoked at most once per chunk within one session.

Bounded impairment experiments must cover loss in both directions, duplicate delivery, reordering, handshake and close loss, stalled readers and writers, and complete loss. An explicit timeout or retry error must replace indefinite waits. Study congestion response with reported retransmissions, loss epochs, congestion-window peaks and RTT. Controlled runs supply evidence for the documented cases. Network fairness against independent transport stacks remains unverified.

## Concurrency and resources

Each session has one owner and one worker. Receiver window memory is at most 8 × 32 × 1,100 payload bytes. The sender caps the connection at 64 outstanding datagrams and at most 32 sequence numbers exposed per stream. Round-robin scheduling lets streams with receiver credit use the shared window. One receiver invocation handles one accepted session; an idle wait and absolute session deadline bound its lifetime. Caller-provided readers, writers and finalization callbacks run synchronously. Callers must arrange their own deadlines on blocking I/O and discard partially written application data after failures. The file CLI stages outputs.

The socket adapter defaults to loopback and requires explicit private-address permission at both ends for controlled LAN tests. Stateless return-routability cookies help avoid allocating a receiver session for spoofed HELLO packets. These cookies are derived with HMAC-SHA-256 from a per-listener random secret. The data path supplies corruption detection and a content digest. Peers on the path or with access to the session header can read and alter traffic, including digests. Use trusted local environments. This protocol has no public-network interoperability, authentication, encryption, NAT rebinding, or migration.
