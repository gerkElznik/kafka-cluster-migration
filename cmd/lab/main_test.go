package main

import (
	"encoding/binary"
	"encoding/json"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestCheckpoint(t *testing.T) {
	var r kgo.Record
	for _, s := range []string{points + "-readers", points} {
		r.Key = binary.BigEndian.AppendUint16(r.Key, uint16(len(s)))
		r.Key = append(r.Key, s...)
	}
	r.Key = binary.BigEndian.AppendUint32(r.Key, 5)
	r.Value = binary.BigEndian.AppendUint16(nil, 0)
	r.Value = binary.BigEndian.AppendUint64(r.Value, 673533)
	r.Value = binary.BigEndian.AppendUint64(r.Value, 647219)
	r.Value = binary.BigEndian.AppendUint16(r.Value, 0)
	if p, up, down, ok := checkpoint(&r, points); !ok || p != 5 || up != 673533 || down != 647219 {
		t.Fatalf("unexpected translation %d %d %d %t", p, up, down, ok)
	}
	if _, _, _, ok := checkpoint(&r, views); ok {
		t.Fatal("accepted a different consumer group")
	}
	r.Value[1] = 1
	if _, _, _, ok := checkpoint(&r, points); ok {
		t.Fatal("accepted an unknown checkpoint version")
	}
	r.Value = r.Value[:3]
	if _, _, _, ok := checkpoint(&r, points); ok {
		t.Fatal("accepted a truncated checkpoint")
	}
}

func TestCheckpointAdvance(t *testing.T) {
	var up, down, source, target positions
	for p := range up {
		source[p] = int64(20000 + p)
		up[p] = source[p] + minCheckpointAdvance
		target[p] = int64(30000 + p)
	}
	down = target
	check := func(mode string) error {
		return checkPositions(mode, points, "modern-kafka", "legacy-kafka", up, down, source, target)
	}
	if err := check("advance"); err != nil {
		t.Fatal(err)
	}
	if check("ready") == nil || check("handoff") == nil {
		t.Fatal("the paused checkpoint passed a normal replication or handoff check")
	}
	down[1] -= maxOffsetGap + 1
	if check("advance") == nil {
		t.Fatal("accepted a stale destination commit during the pause")
	}
	down = target
	// Progress on other partitions cannot compensate for one slow reader.
	up[0] += minCheckpointAdvance
	up[5]--
	if check("advance") == nil {
		t.Fatal("stopped readers before all partitions advanced")
	}
	source[5] = up[5] + minCheckpointAdvance
	if check("advance") == nil {
		t.Fatal("accepted a checkpoint ahead of the reader")
	}
	source[5] = 0
	if check("advance") == nil {
		t.Fatal("accepted a missing checkpoint")
	}
}

func TestHandoffRequiresExactOffsets(t *testing.T) {
	source := positions{11, 12, 13, 14, 15, 16}
	target := positions{21, 22, 23, 24, 25, 26}
	up, down := source, target
	check := func() error {
		return checkPositions("handoff", points, "modern-kafka", "legacy-kafka", up, down, source, target)
	}
	if err := check(); err != nil {
		t.Fatal(err)
	}
	up[0]++
	if check() == nil {
		t.Fatal("accepted a stale source checkpoint")
	}
	up = source
	down[5]--
	if check() == nil {
		t.Fatal("accepted a stale destination commit")
	}
}

func TestDuplicateCannotFillHole(t *testing.T) {
	c := coverage{seen: make([]bool, 4)}
	for _, n := range []int64{1, 1, 3} {
		if err := c.add(makeEvent(views, n, 123)); err != nil {
			t.Fatal(err)
		}
	}
	if c.copies != 1 || c.complete() == nil {
		t.Fatal("missed missing event 2")
	}
	if c.add(makeEvent(points, 2*keys+1, 1)) == nil {
		t.Fatal("accepted unexpected event")
	}
}

func TestOrder(t *testing.T) {
	c := coverage{seen: make([]bool, keys+2)}
	if c.add(makeEvent(views, keys+1, 1)) == nil {
		t.Fatal("accepted sequence 2 before sequence 1")
	}
}

func TestSchedule(t *testing.T) {
	if newSchedule(0, 1).due(30000001) != 150000 {
		t.Fatal("incorrect backlog")
	}
	if key(1) != key(keys+1) || makeEvent(points, keys+1, 1).Seq != 2 {
		t.Fatal("key sequence changed")
	}
}

func TestProducerRestart(t *testing.T) {
	const sent, restart = 12345, 30_000_000
	s := newSchedule(sent, restart)
	if s.first != sent+1 || s.at(s.first) != restart+200 {
		t.Fatal("restart must schedule the next event one interval after startup")
	}
	if s.due(restart) != sent || s.due(restart+1_000_000) != sent+rate {
		t.Fatal("restart generated a backlog for downtime")
	}
}

func TestDecode(t *testing.T) {
	for _, topic := range []string{points, views} {
		e := makeEvent(topic, 42, 12345)
		b, _ := json.Marshal(e)
		r := &kgo.Record{Topic: topic, Key: []byte(key(42)), Value: b}
		if _, err := decode(r); err != nil {
			t.Fatal(err)
		}
		r.Key = []byte("wrong")
		if _, err := decode(r); err == nil {
			t.Fatal("invalid key passed")
		}
	}
}
