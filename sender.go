package ackferry

import (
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

type flight struct {
	frame      packet
	firstSent  time.Duration
	due        time.Duration
	firstToken uint64
	retries    int
}

type outgoing struct {
	reader io.Reader
	digest hash.Hash
	base   uint32
	next   uint32
	eof    bool
	ended  bool
	slots  [windowSize]*flight
}

type sender struct {
	peer       netip.AddrPort
	header     packet
	phase      kind
	options    Options
	progress   time.Duration
	controlDue time.Duration
	controlTx  int
	finishedOK bool

	streams   []outgoing
	nextTurn  int
	pending   int
	ended     int
	nextPace  time.Duration
	window    int
	threshold int
	credit    int
	tx        uint64
	lossUntil uint64
	variance  time.Duration
	stats     Stats
}

func newSender(peer netip.AddrPort, id token, readers []io.Reader, options Options) (*sender, error) {
	if len(readers) < 1 || len(readers) > MaxStreams {
		return nil, invalidStreamCount(len(readers))
	}
	s := &sender{
		peer: peer, header: packet{streams: uint8(len(readers)), id: id},
		phase: hello, options: options, window: 4, threshold: maxFlight,
		streams: make([]outgoing, len(readers)),
		stats: Stats{
			Streams: make([]StreamStats, len(readers)), PeakWindow: 4, CurrentWindow: 4, CurrentRTO: initialRTO,
		},
	}
	for i, reader := range readers {
		if reader == nil {
			return nil, fmt.Errorf("stream %d has a nil reader", i+1)
		}
		s.streams[i].reader = reader
		s.streams[i].digest = sha256.New()
	}
	return s, nil
}

func (s *sender) finished() bool { return s.finishedOK }

func (s *sender) transmit(p packet, send emit) error {
	if err := send(p, s.peer); err != nil {
		return err
	}
	s.stats.DatagramsSent++
	return nil
}

func backoff(base time.Duration, retries int) time.Duration {
	return min(maxRTO, base<<min(retries, 6))
}

func (s *sender) step(now time.Duration, send emit) (time.Duration, error) {
	expires := deadline(0, s.progress, s.options)
	if now >= expires {
		return expires, ErrTimeout
	}
	if s.phase != data {
		if now < s.controlDue {
			return min(s.controlDue, expires), nil
		}
		if s.controlTx > s.options.Retries {
			return now, fmt.Errorf("control packet %d: %w", s.phase, ErrRetries)
		}
		if err := s.transmit(s.header.header(s.phase), send); err != nil {
			return now, err
		}
		if s.controlTx > 0 {
			s.stats.Retransmits++
		}
		s.controlDue = now + backoff(initialRTO, s.controlTx)
		s.controlTx++
		return min(s.controlDue, expires), nil
	}

	if s.ended == len(s.streams) && s.pending == 0 {
		s.enter(closeRequest, now)
		return s.step(now, send)
	}

	if now >= s.nextPace {
		due := s.earliestRetry()
		switch {
		case due != nil && due.due <= now:
			if err := s.retry(now, due, send); err != nil {
				return now, err
			}
		case s.pending < s.window:
			stream := s.readyStream()
			if stream >= 0 {
				if err := s.sendFrame(now, stream, send); err != nil {
					return now, err
				}
			}
		}
	}
	wake := expires
	if due := s.earliestRetry(); due != nil {
		wake = min(wake, max(due.due, s.nextPace))
	}
	if s.pending < s.window && s.readyStream() >= 0 {
		wake = min(wake, s.nextPace)
	}
	return wake, nil
}

func (s *sender) enter(phase kind, now time.Duration) {
	s.phase, s.progress, s.controlDue, s.controlTx = phase, now, now, 0
}

func (s *sender) earliestRetry() *flight {
	var earliest *flight
	for i := range s.streams {
		stream := &s.streams[i]
		for seq := stream.base; seq < stream.next; seq++ {
			p := stream.slots[seq%windowSize]
			if p != nil && (earliest == nil || p.due < earliest.due) {
				earliest = p
			}
		}
	}
	return earliest
}

func (s *sender) readyStream() int {
	for i := range s.streams {
		index := (s.nextTurn + i) % len(s.streams)
		stream := &s.streams[index]
		if !stream.ended && stream.next-stream.base < windowSize {
			return index
		}
	}
	return -1
}

func (s *sender) sendFrame(now time.Duration, index int, send emit) error {
	stream, stats := &s.streams[index], &s.stats.Streams[index]
	p := s.header.header(data)
	p.stream, p.seq = uint8(index), stream.next
	if !stream.eof {
		remaining := MaxStreamBytes - int(stats.Bytes)
		buf := make([]byte, min(ChunkSize, remaining+1))
		n, err := readChunk(stream.reader, buf)
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("read stream %d: %w", index+1, err)
		}
		if n > remaining {
			return fmt.Errorf("stream %d: %w", index+1, ErrStreamLimit)
		}
		stream.eof = errors.Is(err, io.EOF)
		if n > 0 {
			p.body = buf[:n]
			stream.digest.Write(p.body)
			stats.Bytes += uint64(n)
		}
	}
	if len(p.body) == 0 {
		p.kind = end
		p.body = make([]byte, 8, digestSize)
		binary.BigEndian.PutUint64(p.body, stats.Bytes)
		p.body = stream.digest.Sum(p.body)
		stats.SHA256 = hex.EncodeToString(p.body[8:])
		stream.ended = true
		s.ended++
	}
	if err := s.transmit(p, send); err != nil {
		return err
	}
	s.tx++
	stream.slots[stream.next%windowSize] = &flight{
		frame: p, firstSent: now, due: now + s.stats.CurrentRTO, firstToken: s.tx,
	}
	stream.next++
	s.pending++
	s.stats.PeakFlight = max(s.stats.PeakFlight, s.pending)
	s.nextTurn = (index + 1) % len(s.streams)
	s.pace(now)
	return nil
}

func readChunk(reader io.Reader, buf []byte) (int, error) {
	offset, empty := 0, 0
	for offset < len(buf) {
		n, err := reader.Read(buf[offset:])
		if n < 0 || n > len(buf)-offset {
			return offset, errors.New("reader reported an invalid byte count")
		}
		offset += n
		if err != nil {
			return offset, err
		}
		if n == 0 {
			empty++
			if empty >= 100 {
				return offset, io.ErrNoProgress
			}
		} else {
			empty = 0
		}
	}
	return offset, nil
}

func (s *sender) retry(now time.Duration, p *flight, send emit) error {
	if p.retries >= s.options.Retries {
		return fmt.Errorf("stream %d chunk %d: %w", p.frame.stream+1, p.frame.seq, ErrRetries)
	}
	if p.firstToken > s.lossUntil {
		s.stats.WindowBeforeLoss = s.window
		s.threshold = max(2, s.window/2)
		s.window, s.credit = 1, 0
		s.lossUntil = s.tx
		s.stats.LossEvents++
		s.stats.CurrentWindow = s.window
	}
	if err := s.transmit(p.frame, send); err != nil {
		return err
	}
	p.retries++
	p.due = now + backoff(s.stats.CurrentRTO, p.retries)
	s.stats.Retransmits++
	s.pace(now)
	return nil
}

func (s *sender) pace(now time.Duration) {
	rtt := s.stats.SmoothedRTT
	if rtt == 0 {
		rtt = 20 * time.Millisecond
	}
	s.nextPace = now + max(time.Millisecond, min(100*time.Millisecond, rtt/time.Duration(s.window)))
}

func (s *sender) input(now time.Duration, from netip.AddrPort, wire []byte, send emit) error {
	if now >= deadline(0, s.progress, s.options) {
		return ErrTimeout
	}
	if from != s.peer {
		return nil
	}
	p, ok := decode(wire)
	if !ok {
		s.stats.Malformed++
		return nil
	}
	if p.id != s.header.id || p.streams != s.header.streams {
		return nil
	}
	if s.phase == hello && p.kind == challenge {
		s.header.cookie = p.cookie
		s.enter(open, now)
		return nil
	}
	if p.cookie != s.header.cookie {
		return nil
	}
	switch {
	case s.phase == open && p.kind == ready:
		s.enter(data, now)
	case s.phase == data && p.kind == ack:
		s.acknowledge(now, p)
	case s.phase == closeRequest && p.kind == closed:
		if err := s.transmit(s.header.header(confirm), send); err != nil {
			return err
		}
		s.finishedOK = true
	}
	return nil
}

func (s *sender) acknowledge(now time.Duration, p packet) {
	stream := &s.streams[p.stream]
	if p.seq > stream.next || (p.bitmap != 0 && stream.next-p.seq < windowSize &&
		p.bitmap>>(stream.next-p.seq) != 0) {
		s.stats.Malformed++
		return
	}
	var sample *flight
	progress := p.seq > stream.base
	for seq := stream.base; seq < stream.next; seq++ {
		slot := &stream.slots[seq%windowSize]
		if *slot == nil {
			continue
		}
		if seq >= p.seq && (seq-p.seq >= windowSize || (p.bitmap>>(seq-p.seq))&1 == 0) {
			continue
		}
		transmission := *slot
		if transmission.retries == 0 && (sample == nil || transmission.firstSent > sample.firstSent) {
			sample = transmission
		}
		if transmission.firstToken > s.lossUntil {
			s.grow()
		}
		*slot = nil
		s.pending--
		progress = true
	}
	stream.base = max(stream.base, p.seq)
	if sample != nil {
		s.sampleRTT(max(time.Millisecond, now-sample.firstSent))
	}
	if progress {
		s.progress = now
	}
}

func (s *sender) grow() {
	if s.window >= maxFlight {
		return
	}
	if s.window < s.threshold {
		s.window++
	} else {
		s.credit++
		if s.credit >= s.window {
			s.credit = 0
			s.window++
		}
	}
	s.stats.PeakWindow = max(s.stats.PeakWindow, s.window)
	s.stats.CurrentWindow = s.window
}

func (s *sender) sampleRTT(measured time.Duration) {
	rtt := s.stats.SmoothedRTT
	if rtt == 0 {
		rtt, s.variance = measured, measured/2
	} else {
		// Update variance against the previous estimate before adjusting RTT.
		delta := max(rtt-measured, measured-rtt)
		s.variance = (3*s.variance + delta) / 4
		rtt = (7*rtt + measured) / 8
	}
	s.stats.SmoothedRTT = rtt
	s.stats.CurrentRTO = min(maxRTO, max(minRTO, rtt+max(5*time.Millisecond, 4*s.variance)))
}
