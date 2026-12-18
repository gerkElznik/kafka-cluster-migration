package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

const eventIntervalUS = 1_000_000 / rate

type schedule struct{ first, origin int64 }

// Continue the event IDs without generating a backlog for time spent stopped.
func newSchedule(sent, now int64) schedule {
	return schedule{first: sent + 1, origin: now - sent*eventIntervalUS}
}

func (s schedule) due(now int64) int64 { return (now - s.origin) / eventIntervalUS }
func (s schedule) at(id int64) int64   { return s.origin + id*eventIntervalUS }

func produce(ctx context.Context, db *pgx.Conn, topic, cluster string) error {
	var n int64
	var clean bool
	err := db.QueryRow(ctx, "select sent,clean from streams where topic=$1", topic).Scan(&n, &clean)
	if err != nil {
		return err
	}
	if !clean {
		return fmt.Errorf("previous publisher ended with an unknown outcome. Inspect the Kafka tail before restarting")
	}
	opts := []kgo.Opt{kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(20 * time.Second)}
	if topic == points {
		opts = append(opts, kgo.TransactionalID("loyalty-publisher"))
	} else {
		opts = append(opts, kgo.DisableIdempotentWrite(), kgo.MaxProduceRequestsInflightPerBroker(1))
	}
	c := client(cluster, opts...)
	defer c.Close()

	s := newSchedule(n, time.Now().UnixMicro())
	err = db.QueryRow(ctx, `with claimed as (
		update streams set clean=false,started=$2,last_ack=null
		where topic=$1 and clean and sent=$3 returning topic
	) insert into schedules select topic,$4,$2 from claimed
	  on conflict (topic,first_id) do update set origin_us=excluded.origin_us
	  returning topic`, topic, s.origin, n, s.first).Scan(&topic)
	if err != nil {
		return err
	}
	log.Printf("publishing %s on %s from %d", topic, cluster, s.first)

	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	// SIGTERM freezes the schedule. Finish all events due by then, including
	// the Kafka commit and SQL acknowledgment, before marking a clean stop.
	work := context.Background()
	var target int64
	stopping := false
	abortOnce := topic == points
	for !stopping || n < target {
		if !stopping {
			select {
			case <-ctx.Done():
				stopping = true
			case <-ticker.C:
			}
			target = s.due(time.Now().UnixMicro())
		}
		end := min(n+500, target)
		if end <= n {
			continue
		}
		batch := make([]*kgo.Record, 0, end-n)
		for id := n + 1; id <= end; id++ {
			e := makeEvent(topic, id, s.at(id))
			data, _ := json.Marshal(e)
			batch = append(batch, &kgo.Record{Topic: topic, Key: []byte(key(id)), Value: data})
		}
		if topic == points {
			if err = c.BeginTransaction(); err != nil {
				return err
			}
		}
		if err = c.ProduceSync(work, batch...).FirstErr(); err != nil {
			return err
		}
		if topic == points {
			// Rehearse one abort on each producer start. The next
			// batch retries the same scheduled IDs without advancing sent.
			if abortOnce {
				if err = c.EndTransaction(work, kgo.TryAbort); err != nil {
					return err
				}
				abortOnce = false
				log.Printf("aborted first loyalty batch through %d", end)
				continue
			}
			if err = c.EndTransaction(work, kgo.TryCommit); err != nil {
				return err
			}
		}
		_, err = db.Exec(work, `with ack as (
			update streams set sent=$2,writer=$3,last_ack=clock_timestamp()
			where topic=$1 returning topic,writer,sent,last_ack
		) insert into batches select topic,writer,$4,sent,$5,last_ack from ack`,
			topic, end, cluster, n+1, s.at(n+1))
		if err != nil {
			return err
		}
		n = end
	}
	log.Printf("drained at %d", n)
	_, err = db.Exec(work, "update streams set clean=true where topic=$1", topic)
	return err
}
