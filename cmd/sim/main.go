// Command sim replays one generated workload against each store and prints
// time spent per operation, inbox latency, and disk use over the run.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/AkhilBod/ephemeral-store/internal/segstore"
	"github.com/AkhilBod/ephemeral-store/internal/sqlstore"
	"github.com/AkhilBod/ephemeral-store/internal/workload"
)

type store interface {
	Send(id uint64, from, to uint32, sent int64, p []byte) error
	Opened(id uint64) error
	Expire(now int64) error
	DiskBytes() int64
	Close()
}

type segAdapter struct{ *segstore.Store }

type result struct {
	name                       string
	send, open, expire, fetch  time.Duration
	fetchLat                   []time.Duration
	peakDisk, sumDisk, sumLive int64
	samples                    int
	written, compacted         int64
	recover                    time.Duration
	recoveredMsgs              int
}

func pct(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	return d[int(float64(len(d)-1)*p)]
}

func run(name string, ops []workload.Op, ttl int64, s store, inbox func(uint32) error) result {
	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte(i * 31)
	}
	live := int64(0)
	sizes := map[uint64]uint32{}
	type pend struct {
		id      uint64
		expires int64
	}
	var fifo []pend
	res := result{name: name}
	for _, op := range ops {
		switch op.Kind {
		case workload.Send:
			t := time.Now()
			must(s.Send(op.ID, op.From, op.To, op.T, payload[:op.Size]))
			res.send += time.Since(t)
			live += int64(op.Size)
			sizes[op.ID] = op.Size
			fifo = append(fifo, pend{op.ID, op.T + ttl})
		case workload.Open:
			t := time.Now()
			must(s.Opened(op.ID))
			res.open += time.Since(t)
			if sz, ok := sizes[op.ID]; ok {
				live -= int64(sz)
				delete(sizes, op.ID)
			}
		case workload.Fetch:
			t := time.Now()
			must(inbox(op.To))
			d := time.Since(t)
			res.fetch += d
			res.fetchLat = append(res.fetchLat, d)
		case workload.Tick:
			t := time.Now()
			must(s.Expire(op.T))
			res.expire += time.Since(t)
			for len(fifo) > 0 && fifo[0].expires <= op.T {
				if sz, ok := sizes[fifo[0].id]; ok {
					live -= int64(sz)
					delete(sizes, fifo[0].id)
				}
				fifo = fifo[1:]
			}
			d := s.DiskBytes()
			if d > res.peakDisk {
				res.peakDisk = d
			}
			res.sumDisk += d
			res.sumLive += live
			res.samples++
		}
	}
	sort.Slice(res.fetchLat, func(i, j int) bool { return res.fetchLat[i] < res.fetchLat[j] })
	return res
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	days := flag.Int("days", 45, "simulated days")
	users := flag.Int("users", 1000, "users")
	per := flag.Float64("per", 40, "messages per user per day")
	only := flag.String("only", "", "run just this store")
	flag.Parse()
	cfg := workload.Default()
	cfg.Days, cfg.Users, cfg.MsgsPerDay = *days, *users, *per
	ops := workload.Generate(cfg)
	var sends, opens int
	for _, o := range ops {
		switch o.Kind {
		case workload.Send:
			sends++
		case workload.Open:
			opens++
		}
	}
	fmt.Printf("%d users, %d days, %d messages, %d opened (%.0f%%), TTL %d days unopened\n\n",
		cfg.Users, cfg.Days, sends, opens, 100*float64(opens)/float64(sends), cfg.UnopenedTTL/86400)

	tmp, _ := os.MkdirTemp("", "ephemeral")
	defer os.RemoveAll(tmp)
	var results []result

	for _, batch := range []bool{false, true} {
		if *only != "" && *only != "sqlite" {
			continue
		}
		name := "SQLite, one txn per op"
		if batch {
			name = "SQLite, one txn per hour"
		}
		p := filepath.Join(tmp, fmt.Sprintf("sqlite%v.db", batch))
		s, err := sqlstore.Open(p, cfg.UnopenedTTL, batch)
		must(err)
		r := run(name, ops, cfg.UnopenedTTL, s, func(u uint32) error { _, e := s.Inbox(u, 20); return e })
		s.Close()
		results = append(results, r)
	}
	for _, v := range []struct {
		name string
		at   float64
	}{{"segments, no compaction", 0}, {"segments, compact <50% live", 0.5}, {"segments, compact <25% live", 0.25}} {
		if *only != "" && *only != "seg" {
			continue
		}
		dir := filepath.Join(tmp, fmt.Sprintf("seg%v", v.at))
		s, err := segstore.Open(dir, cfg.UnopenedTTL, v.at)
		must(err)
		r := run(v.name, ops, cfg.UnopenedTTL, segAdapter{s}, func(u uint32) error { _, e := s.Inbox(u, 20); return e })
		r.written, r.compacted = s.Written, s.Compacted
		s.Close()
		t := time.Now()
		s2, err := segstore.Open(dir, cfg.UnopenedTTL, v.at)
		must(err)
		r.recover = time.Since(t)
		r.recoveredMsgs = s2.Live()
		s2.Close()
		results = append(results, r)
	}

	mb := func(b int64) string { return fmt.Sprintf("%.0f MB", float64(b)/1e6) }
	fmt.Printf("%-30s %9s %9s %9s %9s %10s %10s\n", "store", "send", "open", "expire", "fetch", "fetch p50", "fetch p99")
	for _, r := range results {
		fmt.Printf("%-30s %9s %9s %9s %9s %10s %10s\n", r.name,
			r.send.Round(time.Millisecond), r.open.Round(time.Millisecond), r.expire.Round(time.Millisecond),
			r.fetch.Round(time.Millisecond), pct(r.fetchLat, 0.5).Round(time.Microsecond/10), pct(r.fetchLat, 0.99).Round(time.Microsecond/10))
	}
	fmt.Printf("\n%-30s %10s %10s %10s %12s %12s %10s\n", "store", "peak disk", "avg disk", "avg live", "written", "compaction", "recovery")
	for _, r := range results {
		w, c, rec := "-", "-", "-"
		if r.written > 0 {
			w, c = mb(r.written), mb(r.compacted)
			rec = fmt.Sprintf("%s (%d msgs)", r.recover.Round(time.Millisecond), r.recoveredMsgs)
		}
		fmt.Printf("%-30s %10s %10s %10s %12s %12s %10s\n", r.name, mb(r.peakDisk),
			mb(r.sumDisk/int64(r.samples)), mb(r.sumLive/int64(r.samples)), w, c, rec)
	}
}
