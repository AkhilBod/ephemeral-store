// Package workload generates a synthetic disappearing-message workload:
// users send to friends, most messages are opened within hours, the rest
// expire unopened after a fixed TTL. All stores replay the same op list.
package workload

import (
	"math"
	"math/rand"
	"sort"
)

type Kind uint8

const (
	Send Kind = iota
	Open
	Tick
	Fetch
)

type Op struct {
	T    int64
	Kind Kind
	ID   uint64
	From uint32
	To   uint32
	Size uint32
}

type Config struct {
	Users       int
	Friends     int
	MsgsPerDay  float64 // per user
	Days        int
	OpenRate    float64 // share of messages ever opened
	OpenMeanSec float64 // mean delay before opening
	UnopenedTTL int64   // seconds
	FetchEvery  int     // one inbox fetch per this many sends
	Seed        int64
}

const Day = 86400

func Default() Config {
	return Config{Users: 1000, Friends: 20, MsgsPerDay: 40, Days: 45, OpenRate: 0.9,
		OpenMeanSec: 7200, UnopenedTTL: 30 * Day, FetchEvery: 20, Seed: 7}
}

// Traffic weight for second-of-day s: quiet overnight, busy evening.
func weight(s int64) float64 {
	h := float64(s%Day) / 3600
	b := func(c, w float64) float64 {
		d := math.Abs(h - c)
		if d > 12 {
			d = 24 - d
		}
		return math.Exp(-d * d / (2 * w * w))
	}
	return 0.2 + 0.6*b(13, 2.5) + 1.0*b(21, 2.5)
}

func Generate(c Config) []Op {
	r := rand.New(rand.NewSource(c.Seed))
	friends := make([][]uint32, c.Users)
	for u := range friends {
		for i := 0; i < c.Friends; i++ {
			f := uint32(r.Intn(c.Users))
			if int(f) != u {
				friends[u] = append(friends[u], f)
			}
		}
	}
	total := int(float64(c.Users) * c.MsgsPerDay * float64(c.Days))
	end := int64(c.Days) * Day
	ops := make([]Op, 0, total*2+c.Days*24)
	var id uint64
	for len(ops) < cap(ops) && id < uint64(total) {
		t := r.Int63n(end)
		if r.Float64()*1.8 > weight(t) { // rejection sample the daily curve
			continue
		}
		id++
		from := uint32(r.Intn(c.Users))
		fs := friends[from]
		to := fs[r.Intn(len(fs))]
		size := uint32(100 + r.ExpFloat64()*300)
		if size > 4000 {
			size = 4000
		}
		ops = append(ops, Op{T: t, Kind: Send, ID: id, From: from, To: to, Size: size})
		if r.Float64() < c.OpenRate {
			ot := t + 1 + int64(r.ExpFloat64()*c.OpenMeanSec)
			if ot < t+c.UnopenedTTL && ot < end {
				ops = append(ops, Op{T: ot, Kind: Open, ID: id, To: to})
			}
		}
		if int(id)%c.FetchEvery == 0 {
			ops = append(ops, Op{T: t, Kind: Fetch, To: uint32(r.Intn(c.Users))})
		}
	}
	for h := int64(3600); h <= end; h += 3600 {
		ops = append(ops, Op{T: h, Kind: Tick})
	}
	sort.SliceStable(ops, func(i, j int) bool {
		if ops[i].T != ops[j].T {
			return ops[i].T < ops[j].T
		}
		return ops[i].Kind < ops[j].Kind
	})
	return ops
}
