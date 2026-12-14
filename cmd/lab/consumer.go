package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

func consume(ctx context.Context, db *pgx.Conn, topic, cluster string) error {
	reset := kgo.NewOffset().AtStart()
	if os.Getenv("RESUME") == "true" {
		reset = kgo.NoResetOffset()
	}
	c := client(cluster, kgo.ConsumeTopics(topic), kgo.ConsumerGroup(topic+"-readers"),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(reset),
		kgo.BlockRebalanceOnPoll(), kgo.SessionTimeout(9*time.Second), kgo.HeartbeatInterval(2*time.Second),
		kgo.FetchMaxWait(75*time.Millisecond))
	defer c.CloseAllowingRebalance()
	for ctx.Err() == nil {
		fs := c.PollRecords(ctx, 250)
		if ctx.Err() != nil {
			break
		}
		if errs := fs.Errors(); len(errs) > 0 {
			return errs[0].Err
		}
		records := fs.Records()
		if len(records) == 0 {
			c.AllowRebalance()
			continue
		}
		// Force a replay of exactly one record. Commit prior batches normally.
		_, err := os.Stat("/tmp/crash")
		crash := err == nil
		if crash {
			records = records[:1]
		}
		work, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err = apply(work, db, cluster, topic, records)
		if err == nil && crash {
			if err = os.Remove("/tmp/crash"); err == nil {
				log.Printf("intentional crash after SQL commit at %s/%d/%d", topic, records[0].Partition, records[0].Offset)
				os.Exit(42)
			}
		}
		if err == nil {
			err = c.CommitRecords(work, records...)
		}
		cancel()
		c.AllowRebalance()
		if err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("commit batch: %w", err)
		}
	}
	return nil
}

func apply(ctx context.Context, db *pgx.Conn, cluster, topic string, records []*kgo.Record) error {
	ids, scheduled, offsets := []int64{}, []int64{}, []int64{}
	parts := []int32{}
	for _, r := range records {
		e, err := decode(r)
		if err != nil {
			return err
		}
		ids = append(ids, e.ID)
		scheduled = append(scheduled, e.Scheduled)
		offsets = append(offsets, r.Offset)
		parts = append(parts, r.Partition)
	}
	_, err := db.Exec(ctx, "select apply_batch($1,$2,$3,$4,$5,$6)", topic, cluster, ids, scheduled, parts, offsets)
	return err
}
