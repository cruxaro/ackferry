# Ackferry

Ackferry transfers files as independent ordered streams over a single UDP session. It includes a deterministic link simulator that runs the same sender and receiver as the socket adapter. Use it to see what happens to window size, retries, and delivery when a path loses, delays, or duplicates datagrams.

## Install

Use Go 1.25 or later on macOS or Linux. The library and CLI use only the Go standard library.

Download the [v0.1.0 source archive and SHA-256 manifest](https://github.com/cruxaro/ackferry/releases/tag/v0.1.0)
with access to the private repository. Verify the archive with
`shasum -a 256 -c SHA256SUMS` before extracting it. Run the commands below
from the extracted directory or a source checkout.

```sh
go install ./cmd/ackferry
ackferry version
```

Put the Go binary directory on your path, or build a standalone command with `go build -o ./ackferry ./cmd/ackferry`.

## Send two files

Start a receiver. The output directory must be new and on a filesystem that supports hard links.

```sh
ackferry receive -out received
```

In a second terminal, send any two regular files.

```sh
ackferry send notes.txt measurements.csv
cmp notes.txt received/stream-01.bin
cmp measurements.csv received/stream-02.bin
cat received/manifest.json
```

Each input becomes one stream, in argument order. The manifest appears after verification and contains the generated filename, byte count, and SHA-256 for each stream. A sender's output describes bytes read. A receiver's digest is available after it has verified the stream. The CLI writes diagnostics in JSON to standard output and errors to standard error. JSON durations are in nanoseconds.

The socket binds to IPv4 loopback by default. You can select an alternate literal address and port with `-bind` or `-peer`. For an explicitly selected private network, supply `-allow-private` at both ends and pass each endpoint's literal address. Wildcard and public addresses are rejected. Traffic is readable and modifiable by parties who can observe the path, so use a trusted test environment.

## Repeat a link failure

```sh
ackferry simulate -drop-every 7 -duplicate-every 4 -delay-every 3 \
  -return-drop-every 11 measurements.csv
```

The simulator runs without opening a socket. The same input files and settings generate the same output. The receiver streams bytes into a discard sink and independently computes their hashes. Inspect the retransmit and loss-event counts, current congestion window, peak flight size, and RTT estimate. A delayed datagram receives an additional three one-way link delays, which can reorder it with subsequent datagrams. Run `ackferry simulate -h` for directional impairment flags.

## Library

The socket API borrows an unconnected `net.UDPConn` bound to an allowed literal address. Its caller owns the socket and reader and writer lifetimes. A session handles one direction of payload with bidirectional control. At most eight streams send up to one GiB apiece. Each stream is independently ordered. Application I/O is synchronous, so use readers and writers with the deadlines your application requires. A finalizer can commit outputs after all stream digests pass.

```go
stats, err := ackferry.Send(ctx, conn, peer, []io.Reader{source}, ackferry.Options{})
```

`Receive` calls an `ackferry.Sinks` factory after the handshake. The factory returns one `io.Writer` per stream and can return a single finalization callback. See `go doc ./` for API contracts and [the wire format](docs/protocol.md) for connection and retry semantics.

## Limits and verification

A receiver accepts one session per invocation. Restart it for the next upload. A failed transfer can leave a partial application write through the library. The CLI uses a private directory with generated names, local staging files and a final manifest marker. Normal errors remove its uncommitted staging. A process killed during staging may leave a directory without a manifest. If a sender times out while closing, the receiver may already have published the manifest. Ackferry does not supply peer authentication, encryption, migration, resume, crash durability or compatibility with another UDP transport. Fairness against independent production transports has not been measured.

```sh
go test ./...
go vet ./...
GOMAXPROCS=2 go test -p=1 -parallel=1 -run '^$' -fuzz FuzzDecode -fuzztime 2s
GOMAXPROCS=2 go test -p=1 -run '^$' -bench BenchmarkSimulation -benchmem -benchtime 10x -count 5
```

The benchmark runs one 256 KiB stream through the virtual link. Its output reports simulator CPU work and allocations, not UDP throughput. Its clean and impaired cases use identical content. The 10 iterations per sample and five repeated samples keep the experiment bounded. [Background and design decisions](docs/design.md).
