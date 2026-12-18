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
