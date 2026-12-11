# Security boundaries

Ackferry is intended for controlled local networks. Its default bind and peer addresses are loopback. Private-address mode requires explicit addresses and opt-in. Address checks apply to unconnected UDP sockets, destination addresses and sources. A listener accepts one session. The stateless opening cookie reduces allocational work before the peer demonstrates return routability. A valid cookie admits a peer that can receive packets at its claimed address.

An observer on the same path can read, modify or replay traffic. The packet CRC and stream SHA-256 detect accidental corruption and content mismatches. They provide no sender identity or message authentication. Publish no receiver socket directly to an untrusted network.

The decoder accepts bounded, checksummed datagrams and validates reserved fields before indexing stream arrays. Each receive ring allows 32 sequence positions. An ACK can refer only to positions already exposed by that sender. The library does not retain per-source state before OPEN. Link simulation bounds its delivery queue to 4,096 entries. The default idle deadline counts forward progress. Application callbacks are synchronous and are responsible for limiting their own blocking operations.

CLI paths are user-selected on the local machine. Peer messages supply no filenames. Use an output directory inside a parent you control. Opening a regular input file follows local symlinks selected by the caller. The CLI creates a fresh private directory and links each completed file without replacing existing names. Its manifest marks completed output. Stage cleanup does not recurse into other directories. The CLI does not promise filesystem crash durability.
