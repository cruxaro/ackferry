package ackferry

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/netip"
	"time"
)

type incoming struct {
	writer io.Writer
	digest hash.Hash
	base   uint32
	ended  bool
	slots  [windowSize]packet
}

type receiver struct {
	secret        [32]byte
	factory       Sinks
	finalize      func([]StreamStats) error
	options       Options
	streams       []incoming
	peer          netip.AddrPort
	header        packet
	progress      time.Duration
	nextChallenge time.Duration
	drainUntil    time.Duration
	buffered      int
	ended         int
	finishedOK    bool
	stats         Stats
}

func newReceiver(secret [32]byte, factory Sinks, options Options) *receiver {
	return &receiver{secret: secret, factory: factory, options: options}
}

func (r *receiver) finished() bool { return r.finishedOK }

func (r *receiver) transmit(p packet, peer netip.AddrPort, send emit) error {
	if err := send(p, peer); err != nil {
		return err
	}
	r.stats.DatagramsSent++
	return nil
}

func (r *receiver) step(now time.Duration, _ emit) (time.Duration, error) {
	if r.drainUntil > 0 {
		if now >= r.drainUntil {
			r.finishedOK = true
		}
		return r.drainUntil, nil
	}
	expires := deadline(0, r.progress, r.options)
	if now >= expires {
		return expires, ErrTimeout
	}
	return expires, nil
}

func (r *receiver) cookieFor(from netip.AddrPort, p packet) token {
	var identity [35]byte
	addr := from.Addr().As16()
	copy(identity[:16], addr[:])
	binary.BigEndian.PutUint16(identity[16:18], from.Port())
	copy(identity[18:34], p.id[:])
	identity[34] = p.streams
	mac := hmac.New(sha256.New, r.secret[:])
	mac.Write(identity[:])
	return token(mac.Sum(nil))
}

func (r *receiver) input(now time.Duration, from netip.AddrPort, wire []byte, send emit) error {
	if r.drainUntil > 0 {
		if now >= r.drainUntil {
			r.finishedOK = true
			return nil
		}
	} else if now >= deadline(0, r.progress, r.options) {
		return ErrTimeout
	}
	if !allowed(from.Addr(), r.options.AllowPrivate) || from.Port() == 0 ||
		(r.peer.IsValid() && from != r.peer) {
		return nil
	}
	p, ok := decode(wire)
	if !ok {
		r.stats.Malformed++
		return nil
	}
	if !r.peer.IsValid() {
		return r.handshake(now, from, p, send)
	}
	if p.id != r.header.id || p.streams != r.header.streams || p.cookie != r.header.cookie {
		return nil
	}
	if r.drainUntil > 0 {
		switch p.kind {
		case confirm:
			r.finishedOK = true
		case closeRequest:
			return r.transmit(r.header.header(closed), from, send)
		}
		return nil
	}
	switch p.kind {
	case open:
		return r.transmit(r.header.header(ready), from, send)
	case data, end:
		if err := r.accept(now, p); err != nil {
			return err
		}
		return r.reply(p.stream, send)
	case closeRequest:
		if r.ended == len(r.streams) {
			if r.finalize != nil {
				if err := r.finalize(append([]StreamStats(nil), r.stats.Streams...)); err != nil {
					return fmt.Errorf("finalize streams: %w", err)
				}
			}
			r.drainUntil = min(r.options.SessionTimeout,
				now+time.Duration(r.options.Retries+1)*maxRTO+100*time.Millisecond)
			return r.transmit(r.header.header(closed), from, send)
		}
	}
	return nil
}

func (r *receiver) handshake(now time.Duration, from netip.AddrPort, p packet, send emit) error {
	switch p.kind {
	case hello:
		if now >= r.nextChallenge {
			r.nextChallenge = now + 2*time.Millisecond
			reply := p.header(challenge)
			reply.cookie = r.cookieFor(from, p)
			return r.transmit(reply, from, send)
		}
	case open:
		expected := r.cookieFor(from, p)
		if !hmac.Equal(p.cookie[:], expected[:]) {
			return nil
		}
		writers, finalize, err := r.factory(int(p.streams))
		if err != nil {
			return fmt.Errorf("accept streams: %w", err)
		}
		if len(writers) != int(p.streams) {
			return errors.New("sink factory returned the wrong number of writers")
		}
		r.streams = make([]incoming, len(writers))
		for i, writer := range writers {
			if writer == nil {
				return fmt.Errorf("stream %d has a nil writer", i+1)
			}
			r.streams[i].writer, r.streams[i].digest = writer, sha256.New()
		}
		r.stats.Streams = make([]StreamStats, len(writers))
		r.peer, r.header, r.finalize, r.progress = from, p, finalize, now
		return r.transmit(r.header.header(ready), from, send)
	}
	return nil
}

func (r *receiver) accept(now time.Duration, p packet) error {
	stream := &r.streams[p.stream]
	if p.seq < stream.base {
		r.stats.Duplicates++
		return nil
	}
	if stream.ended || p.seq-stream.base >= windowSize {
		r.stats.Malformed++
		return nil
	}
	slot := &stream.slots[p.seq%windowSize]
	if slot.kind != 0 {
		r.stats.Duplicates++
		return nil
	}
	if p.seq > stream.base {
		r.stats.OutOfOrder++
	}
	p.body = append([]byte(nil), p.body...)
	*slot = p
	r.buffered++
	r.stats.PeakBuffered = max(r.stats.PeakBuffered, r.buffered)
	r.progress = now
	for !stream.ended {
		slot = &stream.slots[stream.base%windowSize]
		if slot.kind == 0 {
			return nil
		}
		if err := r.deliver(stream, *slot); err != nil {
			return err
		}
		*slot = packet{}
		r.buffered--
		stream.base++
	}
	for _, slot := range stream.slots {
		if slot.kind != 0 {
			return fmt.Errorf("stream %d queued data after its end", p.stream+1)
		}
	}
	return nil
}

func (r *receiver) deliver(stream *incoming, p packet) error {
	stats := &r.stats.Streams[p.stream]
	if p.kind == end {
		digest := stream.digest.Sum(nil)
		if binary.BigEndian.Uint64(p.body[:8]) != stats.Bytes || !bytes.Equal(digest, p.body[8:]) {
			return fmt.Errorf("stream %d: %w", p.stream+1, ErrDigest)
		}
		stats.SHA256 = hex.EncodeToString(digest)
		stream.ended = true
		r.ended++
		return nil
	}
	if stats.Bytes+uint64(len(p.body)) > MaxStreamBytes {
		return fmt.Errorf("stream %d: %w", p.stream+1, ErrStreamLimit)
	}
	written, err := stream.writer.Write(p.body)
	if err == nil && written != len(p.body) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return fmt.Errorf("write stream %d: %w", p.stream+1, err)
	}
	stream.digest.Write(p.body)
	stats.Bytes += uint64(len(p.body))
	return nil
}

func (r *receiver) reply(index uint8, send emit) error {
	stream := &r.streams[index]
	p := r.header.header(ack)
	p.stream, p.seq = index, stream.base
	for shift := uint32(1); shift < windowSize; shift++ {
		if stream.slots[(stream.base+shift)%windowSize].kind != 0 {
			p.bitmap |= 1 << shift
		}
	}
	return r.transmit(p, r.peer, send)
}
