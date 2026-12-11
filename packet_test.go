package ackferry

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func TestWireLayoutAndCorruption(t *testing.T) {
	p := packet{kind: data, stream: 1, streams: 2, id: token{1}, cookie: token{2}, seq: 260, body: []byte("v1")}
	wire := p.encode()
	const prefix = "4146525901050102010000000000000000000000000000000200000000000000000000000000000000000104000000007631"
	if hex.EncodeToString(wire[:len(wire)-4]) != prefix {
		t.Fatalf("wrong wire header: %x", wire)
	}
	got, ok := decode(wire)
	if !ok || got.seq != p.seq || got.cookie != p.cookie || got.kind != data || !bytes.Equal(got.body, p.body) {
		t.Fatalf("wrong decoded packet: %+v %v", got, ok)
	}
	wire[48] ^= 0x8
	if _, ok := decode(wire); ok {
		t.Fatal("payload corruption passed checksum")
	}
}

func FuzzDecode(f *testing.F) {
	f.Add([]byte("short"))
	f.Add(packet{kind: hello, id: token{1}, streams: 1}.encode())
	f.Add(packet{kind: data, id: token{1}, cookie: token{3}, streams: 1, body: []byte("abc")}.encode())
	f.Fuzz(func(t *testing.T, wire []byte) {
		if p, ok := decode(wire); ok && !bytes.Equal(p.encode(), wire) {
			t.Fatal("accepted packet failed canonical round trip")
		}
	})
}
