package ackferry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"reflect"
	"testing"
	"time"
)

func TestSimulationMatchesSources(t *testing.T) {
	profile := Profile{
		Delay:            12 * time.Millisecond,
		SenderToReceiver: Impairment{DropEvery: 7, DuplicateEvery: 4, ReorderEvery: 3},
		ReceiverToSender: Impairment{DropEvery: 11, DuplicateEvery: 6, ReorderEvery: 5},
	}
	sources := [][]byte{fixture(31*ChunkSize+13, 1), {}, fixture(79*ChunkSize, 2), fixture(1, 3)}
	run := func() Simulation {
		stats, outputs, finalized, err := simulateFixtures(sources, profile, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if finalized != 1 {
			t.Fatalf("finalize called %d times", finalized)
		}
		for i, src := range sources {
			expectedDigest := fmt.Sprintf("%x", sha256.Sum256(src))
			if !bytes.Equal(outputs[i].Bytes(), src) ||
				stats.Sender.Streams[i].SHA256 != expectedDigest ||
				stats.Receiver.Streams[i].SHA256 != expectedDigest {
				t.Fatalf("stream %d bytes or hash differ", i+1)
			}
		}
		return stats
	}
	stats := run()
	if !reflect.DeepEqual(stats, run()) {
		t.Fatal("simulation is nondeterministic")
	}
	if stats.Dropped == 0 || stats.Duplicated == 0 || stats.Delayed == 0 ||
		stats.Receiver.Duplicates == 0 || stats.Receiver.OutOfOrder == 0 ||
		stats.Sender.Retransmits == 0 || stats.Sender.LossEvents == 0 ||
		stats.Sender.SmoothedRTT == 0 || stats.Sender.WindowBeforeLoss < 1 {
		t.Fatalf("missing impairment or diagnostic events: %+v", stats)
	}
	if stats.Receiver.PeakBuffered > len(sources)*windowSize || stats.Sender.PeakFlight > maxFlight {
		t.Fatalf("window limit exceeded: %+v", stats)
	}
}

func TestControlLoss(t *testing.T) {
	cases := []struct {
		name    string
		outward uint64
		inward  uint64
	}{
		{"open", 2, 0}, {"ready", 0, 2}, {"end-ack", 0, 3},
		{"close-request", 4, 0}, {"closed", 0, 4}, {"confirm", 5, 0},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			stats, outputs, completions, err := simulateFixtures([][]byte{{}}, Profile{
				SenderToReceiver: Impairment{DropEvery: test.outward},
				ReceiverToSender: Impairment{DropEvery: test.inward},
			}, Options{})
			if err != nil || stats.Dropped == 0 || completions != 1 || outputs[0].Len() != 0 {
				t.Fatalf("control recovery: dropped=%d completions=%d error=%v", stats.Dropped, completions, err)
			}
			if test.name == "confirm" {
				if stats.Receiver.Duration <= stats.Sender.Duration+maxRTO {
					t.Fatalf("receiver did not wait through confirmation loss: %+v", stats)
				}
			} else if stats.Sender.Retransmits == 0 {
				t.Fatal("lost exchange showed no retransmission")
			}
		})
	}
}

func TestBlackoutAndNoProgress(t *testing.T) {
	blackout := Profile{SenderToReceiver: Impairment{DropEvery: 1}}
	stats, _, completions, err := simulateFixtures([][]byte{[]byte("hello")}, blackout, Options{Retries: 2})
	if !errors.Is(err, ErrRetries) || stats.Sender.Retransmits != 2 || completions != 0 {
		t.Fatalf("expected explicit retry limit: %+v %v", stats, err)
	}
	_, _, _, err = simulateFixtures([][]byte{[]byte("hello")}, blackout, Options{IdleTimeout: 50 * time.Millisecond})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("expected explicit idle timeout: %v", err)
	}
	_, err = Simulate(context.Background(), []io.Reader{noProgress{}}, discardSinks, Options{}, Profile{})
	if !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("expected bounded read attempts: %v", err)
	}
}

func TestCloseDrainHonorsTotalDeadline(t *testing.T) {
	total := 400 * time.Millisecond
	stats, _, published, err := simulateFixtures([][]byte{{}}, Profile{
		SenderToReceiver: Impairment{DropEvery: 5},
	}, Options{IdleTimeout: 100 * time.Millisecond, SessionTimeout: total})
	if err != nil || published != 1 || stats.Dropped != 1 || stats.Receiver.Duration != total {
		t.Fatalf("expected published output and bounded drain: %+v (%v)", stats, err)
	}
}

func TestCanceledSimulation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Simulate(ctx, []io.Reader{bytes.NewReader(nil)}, discardSinks, Options{}, Profile{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled simulation: %v", err)
	}
}

type noProgress struct{}

func (noProgress) Read([]byte) (int, error) { return 0, nil }

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestWriterAndFinalizerErrors(t *testing.T) {
	sinkErr := errors.New("finalizer rejected the transfer")
	cases := []struct {
		writer   io.Writer
		finalize func([]StreamStats) error
		want     error
	}{
		{writer: shortWriter{}, want: io.ErrShortWrite},
		{writer: io.Discard, finalize: func([]StreamStats) error { return sinkErr }, want: sinkErr},
	}
	for _, test := range cases {
		sinks := func(int) ([]io.Writer, func([]StreamStats) error, error) {
			return []io.Writer{test.writer}, test.finalize, nil
		}
		_, err := Simulate(context.Background(), []io.Reader{bytes.NewReader([]byte("input"))}, sinks, Options{}, Profile{})
		if !errors.Is(err, test.want) {
			t.Fatalf("expected %v, got %v", test.want, err)
		}
	}
}

func TestReceiverWindowAndDigestVerification(t *testing.T) {
	var delivered bytes.Buffer
	r, from, header := connectedReceiver(t, &delivered)
	send := func(packet, netip.AddrPort) error { return nil }
	for i := uint32(1); i < windowSize; i++ {
		p := header.header(data)
		p.seq, p.body = i, []byte{byte(i)}
		if err := r.input(time.Duration(i), from, p.encode(), send); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(windowSize); i < 1024; i++ {
		p := header.header(data)
		p.seq, p.body = i, []byte("overflow")
		if err := r.input(time.Duration(i), from, p.encode(), send); err != nil {
			t.Fatal(err)
		}
	}
	if delivered.Len() != 0 || r.buffered != 31 || r.stats.Malformed != 1024-windowSize {
		t.Fatalf("unexpected receive state: %+v", r.stats)
	}
	p := header.header(data)
	p.seq, p.body = 0, []byte{0}
	if err := r.input(time.Second, from, p.encode(), send); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(delivered.Bytes(), incrementingBytes(windowSize)) || r.buffered != 0 {
		t.Fatalf("ordered output %v, buffered %d", delivered.Bytes(), r.buffered)
	}
	if err := r.input(time.Second, from, p.encode(), send); err != nil || delivered.Len() != windowSize {
		t.Fatalf("duplicate delivery changed output: %v", err)
	}
	p = header.header(end)
	p.seq, p.body = windowSize, make([]byte, digestSize)
	if err := r.input(time.Second, from, p.encode(), send); !errors.Is(err, ErrDigest) {
		t.Fatalf("expected digest error: %v", err)
	}
}

func incrementingBytes(n int) []byte {
	result := make([]byte, n)
	for i := range result {
		result[i] = byte(i)
	}
	return result
}

func connectedReceiver(t *testing.T, output io.Writer) (*receiver, netip.AddrPort, packet) {
	t.Helper()
	options, _ := (Options{}).defaults()
	calls := 0
	r := newReceiver([32]byte{5}, func(int) ([]io.Writer, func([]StreamStats) error, error) {
		calls++
		return []io.Writer{output}, nil, nil
	}, options)
	peer := netip.MustParseAddrPort("127.0.0.1:5000")
	var reply packet
	send := func(p packet, _ netip.AddrPort) error { reply = p; return nil }
	initial := packet{kind: hello, id: token{1}, streams: 1}
	if err := r.input(0, peer, initial.encode(), send); err != nil || calls != 0 || reply.kind != challenge {
		t.Fatalf("HELLO response %+v, accepts %d, error %v", reply, calls, err)
	}
	response := reply.header(open)
	different := netip.MustParseAddrPort("127.0.0.1:6000")
	if err := r.input(0, different, response.encode(), send); err != nil || calls != 0 {
		t.Fatalf("different endpoint opened a session: %v", err)
	}
	if err := r.input(0, peer, response.encode(), send); err != nil || calls != 1 || reply.kind != ready {
		t.Fatalf("valid OPEN response %+v, accepts %d, error %v", reply, calls, err)
	}
	return r, peer, response
}

func TestLoopbackUDPAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, server := listenLoopback(t), listenLoopback(t)
	var received bytes.Buffer
	done := make(chan error, 1)
	go func() {
		_, err := Receive(ctx, server, func(int) ([]io.Writer, func([]StreamStats) error, error) {
			return []io.Writer{&received}, nil, nil
		}, Options{})
		done <- err
	}()
	input := fixture(7191, 12)
	peer := server.LocalAddr().(*net.UDPAddr).AddrPort()
	_, sendErr := Send(ctx, client, peer, []io.Reader{bytes.NewReader(input)}, Options{})
	if receiveErr := <-done; receiveErr != nil || sendErr != nil || !bytes.Equal(received.Bytes(), input) {
		t.Fatalf("send error: %v, receive error: %v, got %d bytes", sendErr, receiveErr, received.Len())
	}
	interrupted, interrupt := context.WithCancel(context.Background())
	time.AfterFunc(25*time.Millisecond, interrupt)
	_, err := Receive(interrupted, server, discardSinks, Options{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled receiver: %v", err)
	}
}

func listenLoopback(t *testing.T) *net.UDPConn {
	t.Helper()
	addr := netip.MustParseAddrPort("127.0.0.1:0")
	conn, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(addr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func simulateFixtures(input [][]byte, profile Profile, options Options) (Simulation, []bytes.Buffer, int, error) {
	var completed int
	output := make([]bytes.Buffer, len(input))
	readers := make([]io.Reader, len(input))
	for i := range readers {
		readers[i] = bytes.NewReader(input[i])
	}
	sinks := func(n int) ([]io.Writer, func([]StreamStats) error, error) {
		writers := make([]io.Writer, n)
		for i := range writers {
			writers[i] = &output[i]
		}
		return writers, func([]StreamStats) error { completed++; return nil }, nil
	}
	stats, err := Simulate(context.Background(), readers, sinks, options, profile)
	return stats, output, completed, err
}

func fixture(n int, seed uint32) []byte {
	out := make([]byte, n)
	for i := range out {
		seed = 1664525*seed + 1013904223
		out[i] = byte(seed >> 24)
	}
	return out
}

func discardSinks(n int) ([]io.Writer, func([]StreamStats) error, error) {
	writers := make([]io.Writer, n)
	for i := range writers {
		writers[i] = io.Discard
	}
	return writers, nil, nil
}

func BenchmarkSimulation(b *testing.B) {
	src := fixture(256<<10, 3)
	for _, test := range []struct {
		name    string
		profile Profile
	}{
		{"Clean", Profile{}},
		{"Impaired", Profile{SenderToReceiver: Impairment{DropEvery: 9, DuplicateEvery: 7, ReorderEvery: 5}}},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.SetBytes(int64(len(src)))
			for b.Loop() {
				_, err := Simulate(context.Background(), []io.Reader{bytes.NewReader(src)}, discardSinks, Options{}, test.profile)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
