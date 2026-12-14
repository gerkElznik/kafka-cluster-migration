package main

import (
	"encoding/json"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestSchedule(t *testing.T) {
	if due(1, 30000001) != 150000 {
		t.Fatal("incorrect backlog")
	}
	if key(1) != key(keys+1) || makeEvent(points, keys+1, 1).Seq != 2 {
		t.Fatal("key sequence changed")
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
