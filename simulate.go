package ackferry

import (
	"container/heap"
	"context"
	"errors"
	"io"
	"net/netip"
	"time"
)

// Impairment defines deterministic events applied independently in each
// direction. Zero disables an event. Delayed packets receive an extra three
// one-way delays. Duplicates follow their original by one millisecond.
type Impairment struct {
	DropEvery      uint64
	DuplicateEvery uint64
	ReorderEvery   uint64
}

// Profile defines the virtual link. A zero one-way delay uses 8 ms.
type Profile struct {
	Delay            time.Duration
	SenderToReceiver Impairment
	ReceiverToSender Impairment
}

// Simulation reports the virtual clock, endpoint diagnostics and link events.
type Simulation struct {
	Elapsed    time.Duration `json:"elapsed_ns"`
	Dropped    uint64        `json:"dropped"`
	Duplicated uint64        `json:"duplicated"`
	Delayed    uint64        `json:"delayed"`
	Sender     Stats         `json:"sender"`
	Receiver   Stats         `json:"receiver"`
}

// Simulate exercises the UDP session code with a virtual clock, payload
// readers and caller-provided sinks. Both peers use the same Options.
func Simulate(ctx context.Context, readers []io.Reader, sinks Sinks, options Options, profile Profile) (Simulation, error) {
	options, err := options.defaults()
	if err != nil {
		return Simulation{}, err
	}
	if profile.Delay == 0 {
		profile.Delay = 8 * time.Millisecond
	}
	if profile.Delay < time.Millisecond || profile.Delay > time.Second {
		return Simulation{}, errors.New("simulation delay must be between 1ms and 1s")
	}
	if sinks == nil {
		return Simulation{}, errors.New("sink factory is required")
	}
	address := [2]netip.AddrPort{
		netip.MustParseAddrPort("127.0.0.1:11111"), netip.MustParseAddrPort("127.0.0.1:22222"),
	}
	sender, err := newSender(address[1], token{1}, readers, options)
	if err != nil {
		return Simulation{}, err
	}
	receiver := newReceiver([32]byte{1}, sinks, options)
	machines := [2]machine{sender, receiver}
	link := [2]Impairment{profile.SenderToReceiver, profile.ReceiverToSender}
	var counters [2]uint64
	var now time.Duration
	var events deliveryQueue
	var sim Simulation
	var serial uint64
	finish := func(err error) (Simulation, error) {
		sim.Elapsed = now
		sim.Sender, sim.Receiver = sender.stats, receiver.stats
		return sim, err
	}
	makeEmitter := func(i int) emit {
		return func(p packet, _ netip.AddrPort) error {
			counters[i]++
			rule, number := link[i], counters[i]
			if applicable(rule.DropEvery, number) {
				sim.Dropped++
				return nil
			}
			if len(events) > 4094 {
				return errors.New("simulation delivery queue limit exceeded")
			}
			serial++
			event := delivery{when: now + profile.Delay, serial: serial, from: i, wire: p.encode()}
			if applicable(rule.ReorderEvery, number) {
				event.when += 3 * profile.Delay
				sim.Delayed++
			}
			heap.Push(&events, event)
			if applicable(rule.DuplicateEvery, number) {
				serial++
				event.serial = serial
				event.when += time.Millisecond
				heap.Push(&events, event)
				sim.Duplicated++
			}
			return nil
		}
	}
	emits := [2]emit{makeEmitter(0), makeEmitter(1)}
	diagnostics := [2]*Stats{&sender.stats, &receiver.stats}
	for {
		if err := ctx.Err(); err != nil {
			return finish(err)
		}
		for len(events) > 0 && events[0].when <= now {
			event := heap.Pop(&events).(delivery)
			index := 1 - event.from
			target := machines[index]
			if !target.finished() {
				err := target.input(now, address[event.from], event.wire, emits[index])
				if err != nil || target.finished() {
					diagnostics[index].Duration = now
				}
				if err != nil {
					return finish(err)
				}
			}
		}
		wake := time.Duration(1<<63 - 1)
		for i, state := range machines {
			if state.finished() {
				continue
			}
			next, err := state.step(now, emits[i])
			if err != nil || state.finished() {
				diagnostics[i].Duration = now
			}
			if err != nil {
				return finish(err)
			}
			if !state.finished() {
				wake = min(wake, next)
			}
		}
		if sender.finished() && receiver.finished() {
			return finish(nil)
		}
		if len(events) > 0 {
			wake = min(wake, events[0].when)
		}
		if wake <= now {
			return finish(errors.New("session did not advance the simulation clock"))
		}
		now = wake
	}
}

func applicable(interval, ordinal uint64) bool {
	return interval != 0 && ordinal%interval == 0
}

type delivery struct {
	when   time.Duration
	serial uint64
	from   int
	wire   []byte
}

type deliveryQueue []delivery

func (q deliveryQueue) Len() int { return len(q) }
func (q deliveryQueue) Less(i, j int) bool {
	return q[i].when < q[j].when || (q[i].when == q[j].when && q[i].serial < q[j].serial)
}
func (q deliveryQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *deliveryQueue) Push(value any) {
	*q = append(*q, value.(delivery))
}
func (q *deliveryQueue) Pop() any {
	last := len(*q) - 1
	value := (*q)[last]
	(*q)[last] = delivery{}
	*q = (*q)[:last]
	return value
}
