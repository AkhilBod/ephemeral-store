// Package sqlstore is the baseline: one SQLite table, rows deleted when a
// message is opened and swept with a range delete when the TTL runs out.
package sqlstore

import (
	"database/sql"
	"os"

	_ "modernc.org/sqlite"
)

type Store struct {
	path                   string
	db                     *sql.DB
	ins, del, sweep, inbox *sql.Stmt
	ttl                    int64
	batch                  bool
	tx                     *sql.Tx
}

// With batch set, writes between Expire calls share one transaction.
func Open(path string, ttl int64, batch bool) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"PRAGMA journal_mode=WAL", "PRAGMA synchronous=OFF",
		`CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY, recipient INTEGER, sent INTEGER, expires INTEGER, payload BLOB)`,
		"CREATE INDEX IF NOT EXISTS by_recipient ON messages(recipient, sent)",
		"CREATE INDEX IF NOT EXISTS by_expiry ON messages(expires)",
	} {
		if _, err := db.Exec(q); err != nil {
			return nil, err
		}
	}
	s := &Store{path: path, db: db, ttl: ttl, batch: batch}
	prep := func(q string) *sql.Stmt {
		st, e := db.Prepare(q)
		if e != nil && err == nil {
			err = e
		}
		return st
	}
	s.ins = prep("INSERT INTO messages VALUES(?,?,?,?,?)")
	s.del = prep("DELETE FROM messages WHERE id=?")
	s.sweep = prep("DELETE FROM messages WHERE expires<=?")
	s.inbox = prep("SELECT id, sent, payload FROM messages WHERE recipient=? ORDER BY sent DESC LIMIT ?")
	return s, err
}

func (s *Store) stmt(st *sql.Stmt) *sql.Stmt {
	if !s.batch {
		return st
	}
	if s.tx == nil {
		tx, err := s.db.Begin()
		if err != nil {
			panic(err)
		}
		s.tx = tx
	}
	return s.tx.Stmt(st)
}

func (s *Store) commit() error {
	if s.tx == nil {
		return nil
	}
	err := s.tx.Commit()
	s.tx = nil
	return err
}

func (s *Store) Send(id uint64, from, to uint32, sent int64, payload []byte) error {
	_, err := s.stmt(s.ins).Exec(int64(id), to, sent, sent+s.ttl, payload)
	return err
}

func (s *Store) Opened(id uint64) error {
	_, err := s.stmt(s.del).Exec(int64(id))
	return err
}

func (s *Store) Expire(now int64) error {
	if _, err := s.stmt(s.sweep).Exec(now); err != nil {
		return err
	}
	return s.commit()
}

func (s *Store) Inbox(user uint32, limit int) (int, error) {
	rows, err := s.stmt(s.inbox).Query(user, limit)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id, sent int64
		var p []byte
		if err := rows.Scan(&id, &sent, &p); err != nil {
			return n, err
		}
		n++
	}
	return n, rows.Err()
}

func (s *Store) DiskBytes() int64 {
	var n int64
	for _, p := range []string{s.path, s.path + "-wal"} {
		if st, err := os.Stat(p); err == nil {
			n += st.Size()
		}
	}
	return n
}

func (s *Store) Close() { s.commit(); s.db.Close() }
