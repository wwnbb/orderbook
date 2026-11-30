# Changelog

## Unreleased (after v0.1.1)

### Changed

- **A quantity that is negative, NaN or ±Inf is refused.** `UpdateDelta`
  and `UpdateSnapshot` return the new `ErrInvalidQuantity` (wrapped) and leave
  the book unchanged. v0.1.1 stored such a quantity as a level and returned
  nil. This is the one change callers are expected to act on: the terminal
  drops a book whose update is refused instead of publishing the bad level.
  A size the caller parses as +Inf (for example "inf" or "1e400" read with
  `strconv.ParseFloat` and its error ignored) is refused too. When an update
  has both a bad price and a bad quantity, `ErrPriceNotRepresentable` is
  returned, as in v0.1.1.
- `GetDepth` with a non-positive depth returns empty slices; v0.1.1 panicked on
  a negative depth.
- A crossed snapshot on a depth-limited book no longer loses levels beyond the
  crossing. v0.1.1 removed the bids at or above the best ask without updating
  its depth counters and then trimmed that many levels again from the worst
  end, which at a small depth limit emptied the bid side. The book now trims
  the levels that actually remain.

### Performance

Each side of the book is a sorted ring buffer of levels instead of a B+tree:

- a delta of k levels costs O(k log depth) plus the levels it moves, never a
  pass over the depth;
- `UpdateDelta` allocates nothing in steady state; v0.1.1 allocated on B+tree
  node splits;
- trimming to the depth limit is O(1) and never copies the side. The sorted
  slice this rewrite started from copied the whole depth every ~depth trims,
  which showed in the tail of the delta path.

Measured on an Apple M1 Pro, deltas of existing levels (benchmarks in
`orderbook_bench_test.go`; the v0.1.1 figures came from running them against
a temporary copy of v0.1.1 that is not kept in the repository):

| update | v0.1.1 | this version |
| --- | --- | --- |
| 1 level, depth 50 | 102 ns | 33 ns |
| 1 level, depth 1000 | 3.1 µs | 33 ns |
| 1 level, depth 5000 | 18 µs | 35 ns |
| 28 levels, depth 5000 | 18.7 µs | 0.62 µs |
| 1000 levels, depth 5000 | 79 µs | 52 µs |

A delta that inserts levels deep in the book (rather than changing existing
ones) moves the shorter half of the side for each insert, which a B+tree does
not do: at depth 5000, an update that inserts or removes 100 levels around the
middle costs ~70 µs against ~19 µs in v0.1.1, while one level there costs
0.7 µs against 9.8 µs. Exchange diff streams change a few levels near the
touch, where every insert and removal is O(1) whatever the depth.
