package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The schedule is independent of Kafka progress. During backpressure the
// difference between due and acknowledged grows without allocating a queue.
func due(start, now int64) int64 { return (now - start) * rate / 1_000_000 }

func produce(ctx context.Context, db *pgx.Conn, topic string) error {
	var n int64
	var cluster string
	var clean bool
	err := db.QueryRow(ctx, "select sent,writer,clean from streams where topic=$1", topic).Scan(&n, &cluster, &clean)
	if err != nil {
		return err
	}
	if !clean {
		return fmt.Errorf("previous publisher ended with an unknown outcome. Inspect the Kafka tail before restarting")
	}
	start := time.Now().UnixMicro() - n*(1_000_000/rate)
	err = db.QueryRow(ctx, `with claimed as (
		update streams set clean=false,started=$2,paused=false
		where topic=$1 and clean and sent=$3 returning topic
	) insert into schedules select topic,$3::bigint+1,$2 from claimed
	  on conflict (topic,first_id) do update set origin_us=excluded.origin_us
	  returning topic`, topic, start, n).Scan(&topic)
	if err != nil {
		return err
	}
	var c *kgo.Client
	defer func() {
		if c != nil {
			c.Close()
		}
	}()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	var stopAt int64
	abortOnce := topic == points
	for {
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
		mode := cluster
		if data, e := os.ReadFile(control); e == nil {
			mode = string(data)
		}
		if ctx.Err() != nil && stopAt == 0 {
			stopAt = max(n, due(start, time.Now().UnixMicro()))
		}
		if ctx.Err() != nil {
			if mode == "pause" {
				return fmt.Errorf("writer paused with pending input, resolve the handoff before stopping")
			}
			if n >= stopAt {
				mode = "stop"
			}
		}
		if mode == "pause" || mode == "stop" {
			if c != nil {
				c.Close()
				c = nil
				log.Printf("drained at %d", n)
			}
			_, err = db.Exec(context.Background(), "update streams set paused=true,clean=$2 where topic=$1", topic, mode == "stop")
			if err != nil || mode == "stop" {
				return err
			}
			continue
		}
		if mode != cluster && c != nil {
			return fmt.Errorf("pause before moving the writer")
		}
		if c == nil {
			cluster = mode
			opts := []kgo.Opt{kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(20 * time.Second)}
			if topic == points {
				opts = append(opts, kgo.TransactionalID("loyalty-publisher"))
			} else {
				opts = append(opts, kgo.DisableIdempotentWrite(), kgo.MaxProduceRequestsInflightPerBroker(1))
			}
			c = client(cluster, opts...)
			log.Printf("publishing %s on %s from %d", topic, cluster, n+1)
		}
		end := min(n+500, due(start, time.Now().UnixMicro()))
		if stopAt > 0 {
			end = min(end, stopAt)
		}
		if end <= n {
			continue
		}
		batch := make([]*kgo.Record, 0, end-n)
		for id := n + 1; id <= end; id++ {
			e := makeEvent(topic, id, start+id*(1_000_000/rate))
			data, _ := json.Marshal(e)
			batch = append(batch, &kgo.Record{Topic: topic, Key: []byte(key(id)), Value: data})
		}
		// Finish this batch even when SIGTERM arrives during a send.
		work := context.Background()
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
			update streams set sent=$2,writer=$3,paused=false,last_ack=clock_timestamp()
			where topic=$1 returning topic,writer,sent,last_ack
		) insert into batches select topic,writer,$4,sent,$5,last_ack from ack`,
			topic, end, cluster, n+1, start+(n+1)*(1_000_000/rate))
		if err != nil {
			return err
		}
		n = end
	}
}
