package orderbook

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"
)

// benchMid is the middle price of the benchmark books, in the book's units.
// The books hold bids at benchMid-1 and below and asks at benchMid+1 and up.
const benchMid = 1_000_000

// benchDepths and benchLevels are the depth and delta size cases of the delta
// benchmarks. A delta lists at most one order per held level, so levels is
// capped at the depth.
var (
	benchDepths = []int{50, 1000, 5000}
	benchLevels = []int{1, 5, 28, 100, 1000}
)

// benchBook returns a book at depth levels per side.
func benchBook(depth int) *OrderBook {
	ob := NewOrderBook(depth)
	asks := make([]Order, depth)
	bids := make([]Order, depth)
	for i := range asks {
		asks[i] = Order{Price: benchMid + float64(i) + 1, Quantity: 1}
		bids[i] = Order{Price: benchMid - float64(i) - 1, Quantity: 1}
	}
	if err := ob.UpdateSnapshot(asks, bids); err != nil {
		panic(err)
	}
	return ob
}

// benchRegion names where in the book a benchmark touches.
func benchRegion(deep bool) string {
	if deep {
		return "deep" // around the middle of the book, the longest run to move
	}
	return "touch"
}

// regionStart is the bid index of the first level a benchmark touches.
func regionStart(depth, levels int, deep bool) int {
	if !deep {
		return 0
	}
	return min(depth/2, max(0, depth-levels))
}

// BenchmarkUpdateDeltaLevels changes the quantity of levels existing levels
// near the touch and deep in the book: the pure level-update cost, which does
// not move any level.
func BenchmarkUpdateDeltaLevels(b *testing.B) {
	for _, depth := range benchDepths {
		for _, levels := range benchLevels {
			for _, deep := range []bool{false, true} {
				b.Run(fmt.Sprintf("depth%d/levels%d/%s", depth, levels, benchRegion(deep)), func(b *testing.B) {
					benchDeltaLevels(b, depth, levels, deep)
				})
			}
		}
	}
}

func benchDeltaLevels(b *testing.B, depth, levels int, deep bool) {
	k := min(levels, depth)
	start := regionStart(depth, k, deep)
	orders := make([]Order, k)
	for j := range orders {
		orders[j] = Order{Price: benchMid - float64(start+j) - 1, Quantity: 1}
	}
	cur := benchBook(depth)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := float64(1 + i%7)
		for j := range orders {
			orders[j].Quantity = q
		}
		cur.UpdateDelta(nil, orders)
	}
}

// BenchmarkDeltaInsertRemove inserts levels deep in the book and removes them
// again, so every update moves the shorter run of levels next to the new
// price. An unlimited book keeps trims out of the measurement.
func BenchmarkDeltaInsertRemove(b *testing.B) {
	for _, depth := range benchDepths {
		for _, levels := range benchLevels {
			for _, deep := range []bool{false, true} {
				b.Run(fmt.Sprintf("depth%d/levels%d/%s", depth, levels, benchRegion(deep)), func(b *testing.B) {
					benchInsertRemove(b, depth, levels, deep)
				})
			}
		}
	}
}

func benchInsertRemove(b *testing.B, depth, levels int, deep bool) {
	k := min(levels, depth)
	start := regionStart(depth, k, deep)
	insert := make([]Order, k)
	remove := make([]Order, k)
	for j := range insert {
		// Half a unit below the held level: a new price between two levels.
		p := benchMid - float64(start+j) - 1.5
		insert[j] = Order{Price: p, Quantity: 1}
		remove[j] = Order{Price: p}
	}
	cur := benchBook(0)
	fillBids(cur, depth)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i&1 == 0 {
			cur.UpdateDelta(nil, insert)
		} else {
			cur.UpdateDelta(nil, remove)
		}
	}
}

// fillBids adds depth bid levels to an empty book.
func fillBids(ob *OrderBook, depth int) {
	bids := make([]Order, depth)
	for i := range bids {
		bids[i] = Order{Price: benchMid - float64(i) - 1, Quantity: 1}
	}
	if err := ob.UpdateDelta(nil, bids); err != nil {
		panic(err)
	}
}

// BenchmarkDeltaTail applies a long stream of random deltas to a book that
// sits at its depth limit, so every insert trims a level, and reports the
// per-update latency distribution. A structure that copies all of its levels
// now and then, or rescans them on every update, shows up as a p99/p999 many
// times the p50; the ring buffer keeps them close. time.Now costs a few tens
// of nanoseconds per update, which is included in the numbers.
func BenchmarkDeltaTail(b *testing.B) {
	for _, depth := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("depth%d", depth), func(b *testing.B) { benchTail(b, depth) })
	}
}

// benchTailStream is the number of distinct random deltas of the tail stream.
const benchTailStream = 1 << 16

func benchTail(b *testing.B, depth int) {
	rng := rand.New(rand.NewSource(1))
	stream := make([][]Order, benchTailStream)
	for i := range stream {
		d := make([]Order, 1+rng.Intn(8))
		for j := range d {
			// Prices all over the book, so inserts land at random depths.
			p := benchMid - float64(1+rng.Intn(2*depth))
			if rng.Intn(2) == 0 {
				// A removal of a level that may or may not exist.
				d[j] = Order{Price: p}
				continue
			}
			d[j] = Order{Price: p, Quantity: float64(1 + rng.Intn(100))}
		}
		stream[i] = d
	}
	cur := benchBook(depth)
	// Keep a bounded sample of the update durations, and touch every page
	// before the timer so the sample's page faults stay out of the numbers.
	dur := make([]int64, min(b.N, 1<<22))
	for i := range dur {
		dur[i] = -1
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		cur.UpdateDelta(nil, stream[i&(benchTailStream-1)])
		dur[i%len(dur)] = int64(time.Since(start))
	}
	b.StopTimer()
	reportTail(b, dur)
}

// reportTail reports the percentiles and the max of a latency sample.
func reportTail(b *testing.B, dur []int64) {
	sort.Slice(dur, func(i, j int) bool { return dur[i] < dur[j] })
	at := func(p float64) float64 {
		i := min(len(dur)-1, int(p*float64(len(dur))))
		return float64(dur[i])
	}
	p50 := at(0.5)
	b.ReportMetric(p50, "p50-ns")
	b.ReportMetric(at(0.99), "p99-ns")
	b.ReportMetric(at(0.999), "p999-ns")
	b.ReportMetric(float64(dur[len(dur)-1]), "max-ns")
	slow := 0
	for _, d := range dur {
		if float64(d) > 5*p50 {
			slow++
		}
	}
	b.ReportMetric(100*float64(slow)/float64(len(dur)), "%>5xp50")
}
