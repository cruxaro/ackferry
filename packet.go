package ackferry

import (
	"encoding/binary"
	"hash/crc32"
)

const (
	// MaxStreams is the maximum independently ordered streams in one session.
	MaxStreams = 8
	// ChunkSize is the maximum application bytes in one DATA frame.
	ChunkSize = 1100
	// MaxStreamBytes limits each stream to one GiB.
	MaxStreamBytes = 1 << 30

	windowSize = 32
	maxFlight  = 64
	maxDataSeq = (MaxStreamBytes + ChunkSize - 1) / ChunkSize
	headerSize = 48
	wireMin    = headerSize + 4
	wireMax    = wireMin + ChunkSize
	digestSize = 40
)

type kind uint8

const (
	hello kind = iota + 1
	challenge
	open
	ready
	data
	end
	ack
	closeRequest
	closed
	confirm
)

type token [16]byte

type packet struct {
	kind    kind
	stream  uint8
	streams uint8
	id      token
	cookie  token
	seq     uint32
	bitmap  uint32
	body    []byte
}

var checksum = crc32.MakeTable(crc32.Castagnoli)

func (p packet) encode() []byte {
	wire := make([]byte, wireMin+len(p.body))
	copy(wire, "AFRY")
	wire[4], wire[5], wire[6], wire[7] = 1, byte(p.kind), p.stream, p.streams
	copy(wire[8:24], p.id[:])
	copy(wire[24:40], p.cookie[:])
	binary.BigEndian.PutUint32(wire[40:44], p.seq)
	binary.BigEndian.PutUint32(wire[44:48], p.bitmap)
	copy(wire[48:], p.body)
	trailer := wire[len(wire)-4:]
	binary.BigEndian.PutUint32(trailer, crc32.Checksum(wire[:len(wire)-4], checksum))
	return wire
}

func decode(wire []byte) (packet, bool) {
	if len(wire) < wireMin || len(wire) > wireMax || string(wire[:4]) != "AFRY" || wire[4] != 1 {
		return packet{}, false
	}
	endBody := len(wire) - 4
	if crc32.Checksum(wire[:endBody], checksum) != binary.BigEndian.Uint32(wire[endBody:]) {
		return packet{}, false
	}
	p := packet{
		kind: kind(wire[5]), stream: wire[6], streams: wire[7],
		id: token(wire[8:24]), cookie: token(wire[24:40]),
		seq: binary.BigEndian.Uint32(wire[40:44]), bitmap: binary.BigEndian.Uint32(wire[44:48]),
		body: wire[48:endBody],
	}
	if p.streams < 1 || p.streams > MaxStreams || p.stream >= p.streams || p.id == (token{}) {
		return packet{}, false
	}
	if (p.cookie == (token{})) != (p.kind == hello) {
		return packet{}, false
	}
	switch p.kind {
	case hello, challenge, open, ready, closeRequest, closed, confirm:
		return p, p.stream == 0 && p.seq == 0 && p.bitmap == 0 && len(p.body) == 0
	case data:
		return p, p.seq < maxDataSeq && p.bitmap == 0 && len(p.body) > 0
	case end:
		return p, p.seq <= maxDataSeq && p.bitmap == 0 && len(p.body) == digestSize
	case ack:
		return p, p.seq <= maxDataSeq+1 && p.bitmap&1 == 0 && len(p.body) == 0
	default:
		return packet{}, false
	}
}

func (p packet) header(k kind) packet {
	return packet{kind: k, streams: p.streams, id: p.id, cookie: p.cookie}
}
