// Package ackferry implements paced, reliable, multiplexed uploads over UDP for
// controlled networks. Application bytes travel from sender to receiver.
package ackferry

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"time"
)

var (
	// ErrTimeout means the session reached its progress or total deadline.
	ErrTimeout = errors.New("session timed out")
	// ErrRetries means a control exchange or chunk exhausted retransmissions.
	ErrRetries = errors.New("retransmission limit reached")
	// ErrDigest means received application bytes conflict with the END frame.
	ErrDigest = errors.New("stream content digest or length did not match")
	// ErrStreamLimit means one stream exceeded MaxStreamBytes.
	ErrStreamLimit = errors.New("stream exceeds the one GiB limit")
)

const (
	initialRTO = 250 * time.Millisecond
	minRTO     = 40 * time.Millisecond
	maxRTO     = 2 * time.Second
	cancelPoll = 20 * time.Millisecond
)

// Options controls resource bounds and permitted socket addresses. A zero
// value uses loopback, 30 seconds without forward progress, a 30 minute total
// session limit, and nine retransmissions per outstanding frame.
type Options struct {
	AllowPrivate   bool
	IdleTimeout    time.Duration
	SessionTimeout time.Duration
	Retries        int
}

func (o Options) defaults() (Options, error) {
	if o.IdleTimeout == 0 {
		o.IdleTimeout = 30 * time.Second
	}
	if o.SessionTimeout == 0 {
		o.SessionTimeout = 30 * time.Minute
	}
	if o.Retries == 0 {
		o.Retries = 9
	}
	if o.IdleTimeout < 10*time.Millisecond || o.SessionTimeout < o.IdleTimeout ||
		o.SessionTimeout > 24*time.Hour || o.Retries < 1 || o.Retries > 32 {
		return Options{}, errors.New("invalid session timeout or retries (idle >=10ms, idle <= total <=24h, retries 1..32)")
	}
	return o, nil
}

// StreamStats records the content that the sender read or the receiver verified.
type StreamStats struct {
	Bytes  uint64 `json:"bytes"`
	SHA256 string `json:"sha256,omitempty"`
}

// Stats describes one endpoint's transfer. Durations in JSON are nanoseconds.
type Stats struct {
	Duration         time.Duration `json:"duration_ns"`
	DatagramsSent    uint64        `json:"datagrams_sent"`
	Retransmits      uint64        `json:"retransmits"`
	LossEvents       uint64        `json:"loss_events"`
	Duplicates       uint64        `json:"duplicates"`
	OutOfOrder       uint64        `json:"out_of_order"`
	Malformed        uint64        `json:"malformed"`
	PeakFlight       int           `json:"peak_flight"`
	PeakWindow       int           `json:"peak_congestion_window"`
	CurrentWindow    int           `json:"current_congestion_window"`
	WindowBeforeLoss int           `json:"window_before_last_loss"`
	PeakBuffered     int           `json:"peak_receive_buffered"`
	SmoothedRTT      time.Duration `json:"smoothed_rtt_ns"`
	CurrentRTO       time.Duration `json:"current_rto_ns"`
	Streams          []StreamStats `json:"streams"`
}

// Sinks opens application writers after return routability is established. It
// must return one writer per stream. A finalizer, if returned, runs after all
// stream digests are verified and before the receiver acknowledges completion.
type Sinks func(streams int) (writers []io.Writer, finalize func([]StreamStats) error, err error)

type emit func(packet, netip.AddrPort) error

type machine interface {
	step(time.Duration, emit) (time.Duration, error)
	input(time.Duration, netip.AddrPort, []byte, emit) error
	finished() bool
}

func randomToken() (token, error) {
	var id token
	for id == (token{}) {
		if _, err := rand.Read(id[:]); err != nil {
			return token{}, err
		}
	}
	return id, nil
}

func allowed(addr netip.Addr, allowPrivate bool) bool {
	addr = addr.Unmap()
	return addr.Zone() == "" && (addr.IsLoopback() || (allowPrivate && addr.IsPrivate()))
}

func checkSocket(conn *net.UDPConn, options Options) error {
	if conn == nil {
		return errors.New("a bound unconnected UDP socket is required")
	}
	local, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok || !allowed(local.AddrPort().Addr(), options.AllowPrivate) || conn.RemoteAddr() != nil {
		return errors.New("socket must be unconnected and bound to an allowed literal address")
	}
	return nil
}

// Send transfers 1..MaxStreams ordered byte streams over conn to peer. It
// replaces conn's read/write deadlines and clears both on return. The caller
// owns the socket and readers. Use one caller and deadline-capable inputs.
func Send(ctx context.Context, conn *net.UDPConn, peer netip.AddrPort, readers []io.Reader, options Options) (Stats, error) {
	options, err := options.defaults()
	if err != nil {
		return Stats{}, err
	}
	if err := checkSocket(conn, options); err != nil {
		return Stats{}, err
	}
	if peer.Port() == 0 || !allowed(peer.Addr(), options.AllowPrivate) {
		return Stats{}, errors.New("peer must use an allowed literal address and a nonzero port")
	}
	peer = netip.AddrPortFrom(peer.Addr().Unmap(), peer.Port())
	id, err := randomToken()
	if err != nil {
		return Stats{}, err
	}
	state, err := newSender(peer, id, readers, options)
	if err != nil {
		return Stats{}, err
	}
	return serve(ctx, conn, state, &state.stats)
}

// Receive accepts one transfer on conn and calls sinks after its handshake.
// It replaces conn's read/write deadlines and clears both on return. The
// caller owns the socket and any partial sink content. The sender may report an error after
// the receiver finalizes if completion acknowledgements never arrive.
func Receive(ctx context.Context, conn *net.UDPConn, sinks Sinks, options Options) (Stats, error) {
	options, err := options.defaults()
	if err != nil {
		return Stats{}, err
	}
	if err := checkSocket(conn, options); err != nil {
		return Stats{}, err
	}
	if sinks == nil {
		return Stats{}, errors.New("sink factory is required")
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return Stats{}, err
	}
	state := newReceiver(secret, sinks, options)
	return serve(ctx, conn, state, &state.stats)
}

func serve(ctx context.Context, conn *net.UDPConn, state machine, stats *Stats) (Stats, error) {
	start := time.Now()
	defer conn.SetDeadline(time.Time{})
	finish := func(err error) (Stats, error) {
		stats.Duration = time.Since(start)
		return *stats, err
	}
	send := func(p packet, peer netip.AddrPort) error {
		deadline := time.Now().Add(cancelPoll)
		if end, ok := ctx.Deadline(); ok {
			deadline = earlier(deadline, end)
		}
		if err := conn.SetWriteDeadline(deadline); err != nil {
			return err
		}
		_, err := conn.WriteToUDPAddrPort(p.encode(), peer)
		return err
	}
	var wire [wireMax + 1]byte
	for {
		if err := ctx.Err(); err != nil {
			return finish(err)
		}
		now := time.Since(start)
		wake, err := state.step(now, send)
		if err != nil || state.finished() {
			return finish(err)
		}
		deadline := earlier(start.Add(wake), time.Now().Add(cancelPoll))
		if end, ok := ctx.Deadline(); ok {
			deadline = earlier(deadline, end)
		}
		if err := conn.SetReadDeadline(deadline); err != nil {
			return finish(err)
		}
		n, addr, err := conn.ReadFromUDPAddrPort(wire[:])
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			return finish(err)
		}
		addr = netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port())
		if err := state.input(time.Since(start), addr, wire[:n], send); err != nil {
			return finish(err)
		}
		if state.finished() {
			return finish(nil)
		}
	}
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func deadline(start, progress time.Duration, options Options) time.Duration {
	return min(start+options.SessionTimeout, progress+options.IdleTimeout)
}

func invalidStreamCount(n int) error {
	return fmt.Errorf("expected 1..%d streams, got %d", MaxStreams, n)
}
