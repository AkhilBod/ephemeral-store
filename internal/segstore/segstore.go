// Package segstore keeps messages in append-only segment files bucketed by
// the day their hard (unopened) TTL runs out. Expiry deletes whole files.
// Opening a message appends a tombstone; the bytes stay until the segment is
// dropped or compacted.
package segstore

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const (
	recMsg  = 1
	recTomb = 2
	hdr     = 1 + 8 + 4 + 8 + 4 // kind id to sent len
	tombLen = 1 + 8
)

type ref struct {
	day  int64
	off  int64
	size uint32 // payload bytes
	to   uint32
	sent int64
}

type segment struct {
	day      int64
	gen      int
	f        *os.File
	size     int64
	liveRecs int64 // bytes of records still live
	ids      []uint64
}

type Store struct {
	dir       string
	ttl       int64
	compactAt float64 // rewrite a segment when live/size drops below this; 0 = never
	segs      map[int64]*segment
	index     map[uint64]ref
	inbox     map[uint32][]uint64
	Written   int64 // bytes written, including compaction
	Compacted int64 // bytes written by compaction
}

func Open(dir string, ttl int64, compactAt float64) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, ttl: ttl, compactAt: compactAt, segs: map[int64]*segment{},
		index: map[uint64]ref{}, inbox: map[uint32][]uint64{}}
	return s, s.recover()
}

func (s *Store) path(day int64, gen int) string {
	return filepath.Join(s.dir, fmt.Sprintf("%06d.%d.seg", day, gen))
}

func (s *Store) seg(day int64) (*segment, error) {
	if g, ok := s.segs[day]; ok {
		return g, nil
	}
	f, err := os.OpenFile(s.path(day, 0), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	g := &segment{day: day, f: f}
	s.segs[day] = g
	return g, nil
}

func (s *Store) Send(id uint64, from, to uint32, sent int64, payload []byte) error {
	day := (sent + s.ttl + 86399) / 86400
	g, err := s.seg(day)
	if err != nil {
		return err
	}
	buf := make([]byte, hdr+len(payload))
	buf[0] = recMsg
	binary.LittleEndian.PutUint64(buf[1:], id)
	binary.LittleEndian.PutUint32(buf[9:], to)
	binary.LittleEndian.PutUint64(buf[13:], uint64(sent))
	binary.LittleEndian.PutUint32(buf[21:], uint32(len(payload)))
	copy(buf[hdr:], payload)
	if _, err := g.f.Write(buf); err != nil {
		return err
	}
	s.index[id] = ref{day: day, off: g.size, size: uint32(len(payload)), to: to, sent: sent}
	g.size += int64(len(buf))
	g.liveRecs += int64(len(buf))
	g.ids = append(g.ids, id)
	s.inbox[to] = append(s.inbox[to], id)
	s.Written += int64(len(buf))
	return nil
}

func (s *Store) dropFromInbox(to uint32, id uint64) {
	ids := s.inbox[to]
	for i, x := range ids {
		if x == id {
			s.inbox[to] = append(ids[:i], ids[i+1:]...)
			return
		}
	}
}

// Opened marks a message viewed: it disappears now, bytes go later.
func (s *Store) Opened(id uint64) error {
	r, ok := s.index[id]
	if !ok {
		return nil
	}
	g := s.segs[r.day]
	var t [tombLen]byte
	t[0] = recTomb
	binary.LittleEndian.PutUint64(t[1:], id)
	if _, err := g.f.Write(t[:]); err != nil {
		return err
	}
	g.size += tombLen
	g.liveRecs -= int64(hdr + r.size)
	s.Written += tombLen
	delete(s.index, id)
	s.dropFromInbox(r.to, id)
	return nil
}

type Msg struct {
	ID      uint64
	Sent    int64
	Payload []byte
}

// Inbox returns up to limit newest unopened messages for a user.
func (s *Store) Inbox(user uint32, limit int) ([]Msg, error) {
	ids := s.inbox[user]
	var out []Msg
	for i := len(ids) - 1; i >= 0 && len(out) < limit; i-- {
		r := s.index[ids[i]]
		p := make([]byte, r.size)
		if _, err := s.segs[r.day].f.ReadAt(p, r.off+hdr); err != nil {
			return nil, err
		}
		out = append(out, Msg{ID: ids[i], Sent: r.sent, Payload: p})
	}
	return out, nil
}

// Expire drops every segment whose whole bucket is past its TTL, then
// compacts segments that are mostly dead.
func (s *Store) Expire(now int64) error {
	for day, g := range s.segs {
		if day*86400 > now {
			continue
		}
		for _, id := range g.ids {
			if r, ok := s.index[id]; ok && r.day == day {
				delete(s.index, id)
				s.dropFromInbox(r.to, id)
			}
		}
		g.f.Close()
		if err := os.Remove(s.path(day, g.gen)); err != nil {
			return err
		}
		delete(s.segs, day)
	}
	if s.compactAt > 0 {
		for _, g := range s.segs {
			if g.size > 1<<20 && float64(g.liveRecs)/float64(g.size) < s.compactAt {
				if err := s.compact(g); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *Store) compact(g *segment) error {
	nf, err := os.OpenFile(s.path(g.day, g.gen+1), os.O_CREATE|os.O_RDWR|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(nf, 1<<20)
	var off int64
	var ids []uint64
	for _, id := range g.ids {
		r, ok := s.index[id]
		if !ok || r.day != g.day {
			continue
		}
		buf := make([]byte, hdr+int(r.size))
		if _, err := g.f.ReadAt(buf, r.off); err != nil {
			return err
		}
		w.Write(buf)
		r.off = off
		s.index[id] = r
		off += int64(len(buf))
		ids = append(ids, id)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	g.f.Close()
	os.Remove(s.path(g.day, g.gen))
	g.f, g.gen, g.size, g.liveRecs, g.ids = nf, g.gen+1, off, off, ids
	s.Written += off
	s.Compacted += off
	return nil
}

func (s *Store) DiskBytes() int64 {
	var n int64
	for _, g := range s.segs {
		n += g.size
	}
	return n
}

func (s *Store) Close() {
	for _, g := range s.segs {
		g.f.Close()
	}
}

// recover rebuilds the in-memory index by scanning every segment.
func (s *Store) recover() error {
	ents, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".seg") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	type pending struct {
		id  uint64
		ref ref
	}
	for _, n := range names {
		parts := strings.Split(strings.TrimSuffix(n, ".seg"), ".")
		day, _ := strconv.ParseInt(parts[0], 10, 64)
		gen, _ := strconv.Atoi(parts[1])
		f, err := os.OpenFile(filepath.Join(s.dir, n), os.O_RDWR|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		g := &segment{day: day, gen: gen, f: f}
		rd := bufio.NewReaderSize(io.NewSectionReader(f, 0, 1<<62), 1<<20)
		var msgs []pending
		dead := map[uint64]bool{}
		var off int64
		h := make([]byte, hdr)
		for {
			k, err := rd.ReadByte()
			if err == io.EOF {
				break
			} else if err != nil {
				return err
			}
			if k == recTomb {
				var b [8]byte
				if _, err := io.ReadFull(rd, b[:]); err != nil {
					return err
				}
				dead[binary.LittleEndian.Uint64(b[:])] = true
				off += tombLen
				continue
			}
			h[0] = k
			if _, err := io.ReadFull(rd, h[1:]); err != nil {
				return err
			}
			id := binary.LittleEndian.Uint64(h[1:])
			to := binary.LittleEndian.Uint32(h[9:])
			sent := int64(binary.LittleEndian.Uint64(h[13:]))
			sz := binary.LittleEndian.Uint32(h[21:])
			if _, err := rd.Discard(int(sz)); err != nil {
				return err
			}
			msgs = append(msgs, pending{id, ref{day: day, off: off, size: sz, to: to, sent: sent}})
			off += int64(hdr + sz)
		}
		g.size = off
		for _, m := range msgs {
			if dead[m.id] {
				continue
			}
			s.index[m.id] = m.ref
			s.inbox[m.ref.to] = append(s.inbox[m.ref.to], m.id)
			g.ids = append(g.ids, m.id)
			g.liveRecs += int64(hdr + m.ref.size)
		}
		s.segs[day] = g
	}
	for u, ids := range s.inbox {
		sort.Slice(ids, func(i, j int) bool { return s.index[ids[i]].sent < s.index[ids[j]].sent })
		s.inbox[u] = ids
	}
	return nil
}

// Live is the number of unopened, unexpired messages in the index.
func (s *Store) Live() int { return len(s.index) }
