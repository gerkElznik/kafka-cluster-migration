// Command lab runs both workloads, changing only the topic and role.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	points     = "points-earned"
	views      = "page-views"
	keys       = 4096
	partitions = 6
	rate       = 5000
	control    = "/tmp/dispatch"
)

var brokers = map[string]string{
	"legacy": "bootstrap.kafka.svc:9092",
	"modern": "kraft-kafka-bootstrap.modern.svc:9092",
}

type event struct {
	ID        int64 `json:"number"`
	Seq       int64 `json:"sequence"`
	Scheduled int64 `json:"scheduled_us"`
	Amount    int64 `json:"amount"`
}

func key(n int64) string { return strconv.FormatInt((n-1)%keys, 10) }
func makeEvent(topic string, n, at int64) event {
	amount := int64(1)
	if topic == points {
		amount = 1 + n%10
	}
	return event{n, 1 + (n-1)/keys, at, amount}
}

func decode(r *kgo.Record) (event, error) {
	var e event
	if err := json.Unmarshal(r.Value, &e); err != nil {
		return e, err
	}
	if e.ID < 1 || e.Scheduled <= 0 || string(r.Key) != key(e.ID) || e != makeEvent(r.Topic, e.ID, e.Scheduled) {
		return e, fmt.Errorf("invalid payload in %s/%d at %d", r.Topic, r.Partition, r.Offset)
	}
	return e, nil
}

func client(cluster string, opts ...kgo.Opt) *kgo.Client {
	addr, ok := brokers[cluster]
	if !ok {
		log.Fatalf("unknown cluster %q", cluster)
	}
	c, err := kgo.NewClient(append(opts, kgo.SeedBrokers(addr))...)
	must(err)
	return c
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	if len(os.Args) < 2 {
		log.Fatal("expected a command")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	if os.Args[1] == "idle" {
		<-ctx.Done()
		return
	}
	if os.Args[1] == "signal" {
		if len(os.Args) != 3 {
			log.Fatal("expected a signal")
		}
		mode := os.Args[2]
		switch mode {
		case "crash":
			must(os.WriteFile("/tmp/crash", nil, 0600))
		case "pause", "legacy", "modern", "stop":
			must(os.WriteFile(control+".new", []byte(mode), 0600))
			must(os.Rename(control+".new", control))
		default:
			log.Fatal("invalid signal")
		}
		return
	}
	db, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	must(err)
	defer db.Close(context.Background())
	topic := os.Getenv("TOPIC")
	switch os.Args[1] {
	case "audit":
		must(audit(ctx, db, os.Args[2:]))
	case "inspect":
		must(inspect(ctx, db, os.Args[2:]))
	case "producer":
		must(produce(ctx, db, topic))
	case "consumer":
		must(consume(ctx, db, topic, os.Getenv("CLUSTER")))
	default:
		log.Fatal("expected producer, consumer or signal")
	}
}
