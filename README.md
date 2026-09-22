# ephemeral-store

A small storage engine for disappearing messages, written in Go, benchmarked against SQLite on a simulated 45 days of chat.

Write-up: https://akhilbod.github.io/writing/ephemeral-store.html

## Idea

Messages that delete themselves get deleted constantly: when they're opened, and when they hit their TTL unopened. In a normal table that is one row delete each time. Here, messages are appended to segment files grouped by the day their TTL runs out, so TTL expiry is deleting a file. Opening a message writes a small tombstone, and the bytes are reclaimed when the segment expires or gets compacted.

- `internal/segstore` - segment files, in-memory index, tombstones, compaction, recovery by scanning segments
- `internal/sqlstore` - the SQLite baseline (pure Go driver, WAL, `synchronous=OFF`)
- `internal/workload` - the synthetic workload: friends, a daily traffic curve, 90% of messages opened after ~2 hours on average, the rest expire after 30 days
- `cmd/sim` - replays the same ops against every store

```
go test ./...
go run ./cmd/sim            # 1,000 users, 45 days, 1.8M messages, ~2 min
```

## Results (M3 MacBook Air)

1,000 users, 45 simulated days, 1.8M messages, 90% opened. Full output in `results/sim.txt`.

| Store | Total time | Inbox p50 | Inbox p99 | Avg disk | Bytes written |
|---|---:|---:|---:|---:|---:|
| SQLite, txn per op | 76.5 s | 45 µs | 69 µs | 58 MB | - |
| SQLite, txn per hour | 45.9 s | 58 µs | 82 µs | 74 MB | - |
| Segments, no compaction | 6.8 s | 15 µs | 35 µs | 347 MB | 779 MB |
| Segments, compact below 25% live | 6.7 s | 14 µs | 22 µs | 52 MB | 988 MB |
| Segments, compact below 50% live | 7.2 s | 13 µs | 21 µs | 51 MB | 1,355 MB |

Average live (unopened, unexpired) data was 33 MB. Recovering the index from 82 MB of segments took 29 ms.

## Limits

Single process, no fsync on either side, and the SQLite driver is the pure-Go one, which is slower than C SQLite. Expiry is rounded up to the end of the day, so an unopened message can outlive its TTL by up to 24 hours. The whole index lives in memory.
