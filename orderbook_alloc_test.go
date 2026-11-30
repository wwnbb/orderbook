package orderbook

import "testing"

// TestUpdateDeltaAllocs checks that a delta allocates nothing in steady state:
// the ring keeps its buffer, so level changes, insertions that trim a full
// book, and structural inserts and removals deep in the book all reuse it.
func TestUpdateDeltaAllocs(t *testing.T) {
	const runs = 200
	for _, depth := range benchDepths {
		ob := benchBook(depth)

		// Changes of existing levels near the touch and around the middle.
		n := min(28, depth)
		touch := make([]Order, n)
		deep := make([]Order, n)
		for j := range touch {
			touch[j] = Order{Price: benchMid - float64(j) - 1, Quantity: 1}
			deep[j] = Order{Price: benchMid - float64(depth/2+j) - 1, Quantity: 1}
		}
		// A new best level and a new worst level: each makes the book one level
		// too deep, so the trim drops the worst level again.
		best := []Order{{Price: benchMid + 0.5, Quantity: 1}}
		worst := []Order{{Price: benchMid - float64(depth) - 0.5, Quantity: 1}}

		// Insertions and removals between held levels of a book with no depth
		// limit: the ring moves the shorter run each time and never grows.
		unlimited := NewOrderBook(0)
		fillBids(unlimited, depth)
		mid := make([]Order, n)
		undo := make([]Order, n)
		for j := range mid {
			p := benchMid - float64(depth/2+j) - 1.5
			mid[j] = Order{Price: p, Quantity: 1}
			undo[j] = Order{Price: p}
		}

		cases := []struct {
			name string
			f    func()
		}{
			{"change levels at touch", func() { ob.UpdateDelta(nil, touch) }},
			{"change levels deep", func() { ob.UpdateDelta(nil, deep) }},
			{"insert best and trim", func() { ob.UpdateDelta(nil, best) }},
			{"insert worst and trim", func() { ob.UpdateDelta(nil, worst) }},
			{"insert and remove deep", func() {
				unlimited.UpdateDelta(nil, mid)
				unlimited.UpdateDelta(nil, undo)
			}},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				if got := testing.AllocsPerRun(runs, c.f); got != 0 {
					t.Fatalf("depth %d, %s: %v allocs/op, want 0", depth, c.name, got)
				}
			})
		}
	}
}
