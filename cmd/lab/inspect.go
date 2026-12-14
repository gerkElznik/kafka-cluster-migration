package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Offsets are always local to one cluster. Never compare them across clusters.
type positions [partitions]int64

func ends(ctx context.Context, a *kadm.Client, t string) (positions, error) {
	var result positions
	meta, err := a.ListTopics(ctx, t)
	if err != nil {
		return result, err
	}
	off, err := a.ListCommittedOffsets(ctx, t)
	if err != nil {
		return result, err
	}
	if len(meta[t].Partitions) != partitions {
		return result, fmt.Errorf("expected six partitions for %s", t)
	}
	for i := range result {
		p := int32(i)
		part := meta[t].Partitions[p]
		row, ok := off.Lookup(t, p)
		if !ok || row.Err != nil || row.Offset <= 0 || len(part.ISR) != 3 {
			return result, fmt.Errorf("partition %d empty, unavailable or under-replicated: %+v", i, row)
		}
		result[i] = row.Offset
	}
	return result, nil
}

func group(ctx context.Context, a *kadm.Client, t string, active bool) (positions, error) {
	var result positions
	name := t + "-readers"
	groups, err := a.DescribeGroups(ctx, name)
	if err != nil {
		return result, err
	}
	g, ok := groups[name]
	if !ok || g.Err != nil {
		return result, fmt.Errorf("reading %s: %v", name, g.Err)
	}
	if active {
		if g.State != "Stable" || len(g.Members) != partitions || len(g.AssignedPartitions()[t]) != partitions {
			return result, fmt.Errorf("%s %s, %d readers", name, g.State, len(g.Members))
		}
		for _, m := range g.Members {
			assigned, ok := m.Assigned.AsConsumer()
			if !ok || len(assigned.Topics) != 1 || len(assigned.Topics[0].Partitions) != 1 {
				return result, errors.New("reader assignment is not one partition")
			}
		}
	} else if len(g.Members) > 0 {
		return result, fmt.Errorf("%s still has %d readers", name, len(g.Members))
	}
	rows, err := a.FetchOffsets(ctx, name)
	if err != nil {
		return result, err
	}
	for i := range result {
		row, ok := rows.Lookup(t, int32(i))
		if !ok || row.Err != nil || row.At < 0 {
			return result, fmt.Errorf("missing %s group position %d", name, i)
		}
		result[i] = row.At
	}
	return result, nil
}

// Read a fixed interval without joining the application group. Control records
// advance the log position even though they have no application payload.
func scan(ctx context.Context, cluster, t string, start, end positions, visit func(*kgo.Record) error) error {
	offsets := map[int32]kgo.Offset{}
	for i := range start {
		if start[i] < end[i] {
			offsets[int32(i)] = kgo.NewOffset().At(start[i])
		}
	}
	if len(offsets) == 0 {
		return nil
	}
	c := client(cluster, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{t: offsets}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.KeepControlRecords(), kgo.FetchMaxWait(40*time.Millisecond))
	defer c.Close()
	pending := len(offsets)
	for pending > 0 {
		fs := c.PollFetches(ctx)
		if es := fs.Errors(); len(es) > 0 {
			return es[0].Err
		}
		for r := range fs.RecordsAll() {
			p := r.Partition
			if start[p] >= end[p] {
				continue
			}
			if r.Offset < end[p] && !r.Attrs.IsControl() {
				if err := visit(r); err != nil {
					return err
				}
			}
			start[p] = r.Offset + 1
			if start[p] >= end[p] {
				pending--
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func last(ctx context.Context, cluster, t string, end positions) (positions, error) {
	var start, ids positions
	for i, n := range end {
		start[i] = max(0, n-64)
	}
	err := scan(ctx, cluster, t, start, end, func(r *kgo.Record) error {
		e, err := decode(r)
		ids[r.Partition] = e.ID
		return err
	})
	return ids, err
}

// The Kafka 4.4 MM2 checkpoint v0 key stores two length-prefixed strings
// followed by a partition. The value starts with version and two int64s.
func checkpoint(r *kgo.Record, t string) (int, int64, int64, bool) {
	b := r.Key
	for _, s := range []string{t + "-readers", t} {
		if len(b) < 2+len(s) || int(binary.BigEndian.Uint16(b)) != len(s) || string(b[2:2+len(s)]) != s {
			return 0, 0, 0, false
		}
		b = b[2+len(s):]
	}
	v := r.Value
	if len(b) != 4 || len(v) < 18 || binary.BigEndian.Uint16(v) != 0 {
		return 0, 0, 0, false
	}
	p := int(binary.BigEndian.Uint32(b))
	return p, int64(binary.BigEndian.Uint64(v[2:10])), int64(binary.BigEndian.Uint64(v[10:18])), p < partitions
}

func translated(ctx context.Context, dst *kadm.Client, from, to, t string, up, down positions, final bool) error {
	name := from + "-" + t + ".checkpoints.internal"
	rows, err := dst.ListCommittedOffsets(ctx, name)
	if err != nil {
		return err
	}
	end, ok := rows.Lookup(name, 0)
	if !ok || end.Offset < 1 {
		return fmt.Errorf("no checkpoints in %s", name)
	}
	var source, target positions
	err = scan(ctx, to, name, positions{max(0, end.Offset-256)}, positions{end.Offset}, func(r *kgo.Record) error {
		p, u, d, valid := checkpoint(r, t)
		if valid {
			source[p], target[p] = u, d
		}
		return nil
	})
	if err != nil {
		return err
	}
	for p := range source {
		if source[p] <= 0 || target[p] <= 0 || up[p]-source[p] > 5000 || source[p]-up[p] > 5000 ||
			target[p]-down[p] > 5000 || down[p]-target[p] > 5000 ||
			(final && (up[p] != source[p] || down[p] != target[p])) {
			return fmt.Errorf("partition %d: source commit %d, checkpoint %d -> %d, destination commit %d", p, up[p], source[p], target[p], down[p])
		}
	}
	fmt.Fprintf(os.Stderr, "checkpoint %v -> %v\n", source, target)
	return nil
}

// Preview without committing offsets. Refuse a skip or a replay that could
// apply an older page view behind a newer view of the same session.
func preview(ctx context.Context, db *pgx.Conn, to, t string, down, end positions) error {
	heads := map[int64]int64{}
	rows, err := db.Query(ctx, "select entity,sequence from heads where topic=$1", t)
	if err != nil {
		return err
	}
	for rows.Next() {
		var k, n int64
		if err := rows.Scan(&k, &n); err != nil {
			return err
		}
		heads[k] = n
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i, n := range down {
		if n > end[i] {
			return errors.New("position beyond end")
		}
		end[i] = min(end[i], n+2048)
	}
	return scan(ctx, to, t, down, end, func(r *kgo.Record) error {
		e, err := decode(r)
		if err != nil {
			return err
		}
		k := (e.ID - 1) % keys
		prev := heads[k]
		if e.Seq > prev+1 || t == views && e.Seq < prev {
			return fmt.Errorf("unsafe sequence for key %d: %d after %d", k, e.Seq, prev)
		}
		heads[k] = max(prev, e.Seq)
		return nil
	})
}

func inspect(ctx context.Context, db *pgx.Conn, args []string) error {
	if len(args) != 4 {
		return errors.New("expected mode topic source destination")
	}
	mode, t, from, to := args[0], args[1], args[2], args[3]
	if t != points && t != views {
		return errors.New("invalid topic")
	}
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	a, b := client(from), client(to)
	defer a.Close()
	defer b.Close()
	src, dst := kadm.NewClient(a), kadm.NewClient(b)
	for {
		err := check(ctx, db, mode, t, from, to, src, dst)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || mode == "status" {
			return err
		}
		fmt.Fprintln(os.Stderr, err)
		time.Sleep(400 * time.Millisecond)
	}
}

func check(ctx context.Context, db *pgx.Conn, mode, t, from, to string, src, dst *kadm.Client) error {
	left, err := ends(ctx, src, t)
	if err != nil {
		return err
	}
	if mode == "direct" {
		up, err := group(ctx, src, t, true)
		if err != nil {
			return err
		}
		for p, n := range up {
			if left[p]-n > 5000 {
				return fmt.Errorf("reader %d lag exceeds 5000", p)
			}
		}
		fmt.Println("six direct readers on", from, up)
		return nil
	}
	right, err := ends(ctx, dst, t)
	if err != nil {
		return err
	}
	if mode == "tail" || mode == "ready" || mode == "active" || mode == "lag" {
		x, err := last(ctx, from, t, left)
		if err != nil {
			return err
		}
		y, err := last(ctx, to, t, right)
		if err != nil {
			return err
		}
		for i, n := range x {
			if n <= 0 || y[i] <= 0 || n-y[i] > rate*2 || y[i]-n > rate*2 || mode == "tail" && n != y[i] {
				return fmt.Errorf("replication pending: %v vs %v", x, y)
			}
		}
		if mode == "lag" {
			return nil
		}
		if mode == "ready" {
			fmt.Printf("latest event IDs (limit %d apart) %v -> %v\n", rate*2, x, y)
		}
		if mode == "tail" {
			return json.NewEncoder(os.Stdout).Encode(right)
		}
	}
	up, err := group(ctx, src, t, mode == "ready")
	if err != nil {
		return err
	}
	down, err := group(ctx, dst, t, mode == "active")
	if err != nil {
		return err
	}
	if mode == "active" {
		for p, n := range down {
			if right[p]-n > 5000 {
				return errors.New("target readers catching up")
			}
		}
		fmt.Println("six destination members active", down)
		return nil
	}
	if mode != "ready" && mode != "handoff" {
		return fmt.Errorf("unknown check %s", mode)
	}
	if mode == "ready" {
		for p, n := range up {
			if left[p]-n > 5000 {
				return fmt.Errorf("source partition %d lag %d exceeds 5000", p, left[p]-n)
			}
		}
	}
	if err := translated(ctx, dst, from, to, t, up, down, mode == "handoff"); err != nil {
		return err
	}
	if mode == "handoff" {
		return preview(ctx, db, to, t, down, right)
	}
	return nil
}
