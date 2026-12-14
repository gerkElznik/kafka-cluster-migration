package main

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A count alone misses a hole paired with an extra copy. Track membership
// independently of the application group and of the results in PostgreSQL.
type coverage struct {
	seen   []bool
	last   [keys]int64
	copies int
}

func (c *coverage) add(e event) error {
	if e.ID < 1 || e.ID >= int64(len(c.seen)) {
		return fmt.Errorf("unexpected event %d", e.ID)
	}
	if c.seen[e.ID] {
		c.copies++
		return nil
	}
	k := (e.ID - 1) % keys
	if e.Seq != c.last[k]+1 {
		return fmt.Errorf("key %d jumped from %d to %d", k, c.last[k], e.Seq)
	}
	c.last[k] = e.Seq
	c.seen[e.ID] = true
	return nil
}

func (c *coverage) complete() error {
	for i := 1; i < len(c.seen); i++ {
		if !c.seen[i] {
			return fmt.Errorf("missing event %d", i)
		}
	}
	return nil
}

func audit(ctx context.Context, db *pgx.Conn, args []string) error {
	if len(args) != 1 || (args[0] != "final" && args[0] != "live") {
		return fmt.Errorf("audit requires live or final")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Minute)
	defer cancel()
	for _, t := range []string{points, views} {
		if err := auditTopic(ctx, db, t, args[0] == "final"); err != nil {
			return fmt.Errorf("%s: %w", t, err)
		}
	}
	return nil
}

type schedule struct{ first, origin int64 }

func auditTopic(ctx context.Context, db *pgx.Conn, t string, final bool) error {
	var n int64
	var clean bool
	var writer string
	if err := db.QueryRow(ctx, "select sent,clean,writer from streams where topic=$1", t).Scan(&n, &clean, &writer); err != nil {
		return err
	}
	if n < 1 || writer != "modern" || final != clean {
		return fmt.Errorf("unexpected publisher state: %s sent=%d clean=%t", writer, n, clean)
	}
	rows, err := db.Query(ctx, "select first_id,origin_us from schedules where topic=$1 order by first_id desc", t)
	if err != nil {
		return err
	}
	var scheduleHistory []schedule
	for rows.Next() {
		var s schedule
		if err := rows.Scan(&s.first, &s.origin); err != nil {
			return err
		}
		scheduleHistory = append(scheduleHistory, s)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := verifyLog(ctx, writer, t, n, final, scheduleHistory); err != nil {
		return err
	}
	// Both logs must contain the same prefix before we give up rollback.
	if !final {
		if err := verifyLog(ctx, "legacy", t, n, false, scheduleHistory); err != nil {
			return err
		}
	}
	var distinct, delivered, effects, invalid int64
	err = db.QueryRow(ctx, `select count(*),sum(attempts),sum(changes),count(*) filter (
        where number<1 or number>$2 or changes<>case when $1='points-earned' then 1 else attempts end)
        from (select number,count(*) attempts,count(*) filter(where effect) changes from receipts
        where topic=$1 and ($3 or number<=$2) group by number) r`, t, n, final).Scan(&distinct, &delivered, &effects, &invalid)
	if err != nil {
		return err
	}
	fmt.Printf("%s distinct=%d deliveries=%d replays=%d effects=%d\n", t, distinct, delivered, delivered-distinct, effects)
	if distinct != n || invalid != 0 {
		return fmt.Errorf("expected %d IDs, %d invalid SQL results", n, invalid)
	}
	if final {
		var ok bool
		if t == points {
			err = db.QueryRow(ctx, `select count(*)=$1 and bool_and(event_id between 1 and $1 and member=(event_id-1)%4096 and points=1+event_id%10) from credits`, n).Scan(&ok)
		} else {
			err = db.QueryRow(ctx, `select count(*)=0 from views full join (
                select (number-1)%4096 session_id,count(*) expected from receipts where topic='page-views' group by 1
            ) r using(session_id) where hits is distinct from expected`).Scan(&ok)
		}
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("business results differ from expected effects")
		}
	}
	return nil
}

// A live scan captures the partition ends after the acknowledged prefix.
// Ignore later IDs until the final audit when both publishers have stopped.
func verifyLog(ctx context.Context, cluster, t string, n int64, final bool, scheduleHistory []schedule) error {
	c := client(cluster)
	defer c.Close()
	end, err := ends(ctx, kadm.NewClient(c), t)
	if err != nil {
		return err
	}
	fmt.Printf("%s/%s checking IDs 1..%d through %v\n", cluster, t, n, end)
	log := coverage{seen: make([]bool, n+1)}
	err = scan(ctx, cluster, t, positions{}, end, func(r *kgo.Record) error {
		e, err := decode(r)
		if err != nil {
			return err
		}
		if !final && e.ID > n {
			return nil
		}
		for _, s := range scheduleHistory {
			if e.ID >= s.first && e.Scheduled == s.origin+e.ID*(1_000_000/rate) {
				return log.add(e)
			}
			if e.ID >= s.first {
				break
			}
		}
		return fmt.Errorf("timestamp outside schedule at event %d", e.ID)
	})
	if err != nil {
		return err
	}
	if err := log.complete(); err != nil {
		return err
	}
	if log.copies != 0 {
		return fmt.Errorf("%s has %d unexpected Kafka copies", cluster, log.copies)
	}
	fmt.Printf("%s/%s complete with zero extra copies\n", cluster, t)
	return nil
}
