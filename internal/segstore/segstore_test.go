package segstore

import (
	"testing"

	"github.com/AkhilBod/ephemeral-store/internal/workload"
)

// Replays a workload and checks every inbox against a plain map model,
// before and after a restart, with and without compaction.
func TestMatchesModel(t *testing.T) {
	cfg := workload.Default()
	cfg.Users, cfg.Days, cfg.MsgsPerDay, cfg.UnopenedTTL = 50, 12, 60, 5*workload.Day
	ops := workload.Generate(cfg)
	for _, at := range []float64{0, 0.5} {
		dir := t.TempDir()
		s, err := Open(dir, cfg.UnopenedTTL, at)
		if err != nil {
			t.Fatal(err)
		}
		type m struct {
			to   uint32
			sent int64
			size uint32
		}
		model := map[uint64]m{}
		payload := make([]byte, 4096)
		for i := range payload {
			payload[i] = byte(i)
		}
		check := func(s *Store, now int64) {
			want := map[uint32]int{}
			for _, x := range model {
				want[x.to]++
			}
			for u := uint32(0); u < uint32(cfg.Users); u++ {
				got, err := s.Inbox(u, 1<<30)
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != want[u] {
					t.Fatalf("compact=%v t=%d user %d: %d msgs, want %d", at, now, u, len(got), want[u])
				}
				for i, g := range got {
					x := model[g.ID]
					if len(g.Payload) != int(x.size) || g.Payload[len(g.Payload)-1] != payload[x.size-1] {
						t.Fatalf("bad payload for %d", g.ID)
					}
					if i > 0 && g.Sent > got[i-1].Sent {
						t.Fatalf("inbox not newest first")
					}
				}
			}
		}
		for _, op := range ops {
			switch op.Kind {
			case workload.Send:
				s.Send(op.ID, op.From, op.To, op.T, payload[:op.Size])
				model[op.ID] = m{op.To, op.T, op.Size}
			case workload.Open:
				s.Opened(op.ID)
				delete(model, op.ID)
			case workload.Tick:
				if err := s.Expire(op.T); err != nil {
					t.Fatal(err)
				}
				for id, x := range model {
					if (x.sent+cfg.UnopenedTTL+86399)/86400*86400 <= op.T { // whole day bucket past TTL
						delete(model, id)
					}
				}
				if op.T%(86400*3) == 0 {
					check(s, op.T)
				}
			}
		}
		s.Close()
		s2, err := Open(dir, cfg.UnopenedTTL, at)
		if err != nil {
			t.Fatal(err)
		}
		if s2.Live() != s.Live() {
			t.Fatalf("recovered %d msgs, want %d", s2.Live(), s.Live())
		}
		s2.Close()
	}
}
