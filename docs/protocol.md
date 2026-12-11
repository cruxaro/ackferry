# Ackferry datagram format

Version 1 uses big-endian integers. One UDP datagram contains one frame. A frame occupies 52–1152 bytes. The largest frame has a 48-byte header, a 1,100-byte payload and a 4-byte checksum.

| Offsets | Field |
| --- | --- |
| 0–3 | ASCII `AFRY` |
| 4 | Version, `1` |
| 5 | Frame type |
| 6 | Zero-based stream index |
| 7 | Total number of streams, 1–8 |
| 8–23 | Nonzero, sender-generated session ID |
| 24–39 | Nonzero return-routability cookie, all-zero only on HELLO |
| 40–43 | Sequence number or cumulative receive cursor |
| 44–47 | Selective acknowledgement bitmap |
| 48 through the last four bytes | Type-specific payload |
| Last four bytes | CRC-32C over every preceding byte |

A receiver ignores invalid lengths, checksums, magic, versions and reserved fields. Control frames use stream zero with zero sequence and bitmap and an empty payload. DATA and END carry a stream sequence and use a zero bitmap. ACK has an empty payload and a bitmap whose least significant bit is zero. Frames with a different address, session ID, stream count or cookie are ignored once established.

| Value | Frame | Direction and payload |
| --- | --- | --- |
| 1 | HELLO | Sender opens a session, cookie is zero. |
| 2 | CHALLENGE | Receiver returns a cookie. |
| 3 | OPEN | Sender returns the cookie. |
| 4 | READY | Receiver has allocated the advertised stream windows. |
| 5 | DATA | Sender transmits 1–1,100 opaque application bytes. |
| 6 | END | Sender transmits a 64-bit stream length followed by a 32-byte SHA-256 digest. |
| 7 | ACK | Receiver sends cumulative and selective receipt state for one stream. |
| 8 | CLOSE | Sender requests finalization after receiving ACKs for all END frames. |
| 9 | CLOSED | Receiver has verified all streams and run the application finalizer. |
| 10 | CONFIRM | Sender received CLOSED and can exit. |

## Opening

The receiver replies to HELLO without allocating per-peer state. Challenges are globally spaced at least 2 ms apart. The cookie is the first 16 bytes of HMAC-SHA-256 over the 16-byte source IP (IPv4 uses its mapped representation), two-byte source port, 16-byte session ID and one-byte stream count. Each listener invocation uses a fresh random 32-byte key. CHALLENGE is the same size as HELLO. Only a valid OPEN invokes the sink factory. Once allocated, duplicate OPEN for the active session receives READY again. Handshake control frames are retried with backoff.

## Sequencing and flow control

A stream's first frame has sequence zero. DATA and END consume one sequence number each. DATA sequence numbers must be below the ceiling of one GiB divided by 1,100 bytes. The reference sender fills each DATA frame before the final DATA, which may be shorter. END can use the next sequence after the last permissible DATA. Sequence numbers never wrap.

The receiver's cursor is the first frame it has yet to deliver to its writer. It accepts frames in the range from the cursor to 31 positions ahead. Out-of-order frames are stored. Buffered DATA is written only when every previous frame in that stream has been written. Low sequence numbers and already occupied slots are duplicate receptions and never cause a second application write. END verifies the ordered length and digest before the cursor advances.

In an ACK, all sequences below the cursor have been delivered. Bit `i` (least significant bit is bit zero) indicates buffered receipt of sequence `cursor + i`. The sender only exposes up to 32 sequence positions from its last cumulative ACK for each stream. Fresh cumulative ACKs return credit. Selective ACKs suppress retransmission and release shared flight capacity without advancing a stream's flow-control credit. ACKs are sent in response to DATA and END, including duplicates. ACK loss is recovered by retransmitting uncovered frames.

## Congestion and retries

The sender starts with four datagrams of flight capacity and a ceiling of 64. It serves streams round robin for new transmissions. Each newly acknowledged frame initially increases the congestion window by one until the threshold. Above the threshold, one window's worth of acknowledged frames adds one slot. Timeout loss sets the threshold to half the previous window, with a minimum of two, and reduces the window to one. One recovery episode covers frames first sent through the latest frame issued at detection time. ACKs for those frames free pressure without growing the congestion window. Expired frames are retried individually under the same pacing clock. Existing packets may remain outstanding above a newly reduced window.

The first unambiguous ACK supplies the first RTT measurement. Later samples use a 1/8 smoothing weight and a 1/4 RTT variation weight. ACKs covering retransmitted frames never supply their RTT sample. The retransmission timeout starts at 250 ms. Subsequent estimates are the smoothed RTT plus four variations (at least 5 ms), clamped to 40 ms–2 s. Retry intervals back off exponentially to at most 2 s. Data pacing spaces datagrams by estimated RTT divided by the congestion window, bounded to 1–100 ms. Handshake and close timing use the initial RTO and independent bounded retries.

## Closing

CLOSE is sent only when all END frames are acknowledged. The receiver finalizes once, emits CLOSED, and answers duplicate CLOSE until it receives CONFIRM or the bounded drain interval ends. The drain interval covers the configured retry count at the maximum RTO plus 100 ms, capped by the receiver's total session deadline. There is no resume identifier or persistent delivery state across runs. The finalizer may have succeeded even if the sender ultimately reports a timeout. Conflicting content, sink failure, or exhausted retries require an application-controlled retry.
