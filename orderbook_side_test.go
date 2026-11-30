package orderbook

import (
	"fmt"
	"testing"
)

// sentinel is the key of every slot of a test ring that holds no level.
const sentinel = int64(-1) << 40

// newRingSide returns a side over a ring of size slots (a power of two) whose
// n levels, keys 10*j for j in [0,n), start at head, and whose other slots
// hold the sentinel level.
func newRingSide(size, head, n int) *side {
	s := &side{buf: make([]level, size), head: head, n: n}
	for i := range s.buf {
		s.buf[i] = level{key: sentinel, quantity: -1}
	}
	for j := 0; j < n; j++ {
		s.buf[(head+j)&(size-1)] = level{key: int64(10 * j), quantity: float64(j + 1)}
	}
	return s
}

// levelsOf returns the side's levels, worst first.
func levelsOf(s *side) []level {
	out := make([]level, s.len())
	for j := range out {
		out[j] = *s.at(j)
	}
	return out
}

// checkRing verifies the invariants every side keeps: a power-of-two ring, a
// head inside it, and no more levels than slots.
func checkRing(t *testing.T, s *side) {
	t.Helper()
	if len(s.buf) == 0 || len(s.buf)&(len(s.buf)-1) != 0 {
		t.Fatalf("ring length %d is not a power of two", len(s.buf))
	}
	if s.n < 0 || s.n > len(s.buf) {
		t.Fatalf("%d levels in a ring of %d", s.n, len(s.buf))
	}
	if s.head < 0 || s.head >= len(s.buf) {
		t.Fatalf("head %d outside the ring of %d", s.head, len(s.buf))
	}
}

// checkShift runs one shift over every window position of a small ring and
// verifies that exactly the moved levels changed place and that no slot
// outside the window and the destination was written.
func checkShift(t *testing.T, size, head, n, from, count int, down bool) {
	t.Helper()
	s := newRingSide(size, head, n)
	old := levelsOf(s)
	oldBuf := append([]level(nil), s.buf...)
	if down {
		s.moveDown(from, count)
	} else {
		s.moveUp(from, count)
	}
	checkRing(t, s)

	for j := 0; j < n; j++ {
		want := old[j]
		if down && j >= from-1 && j < from+count-1 {
			want = old[j+1]
		}
		if !down && j >= from+1 && j < from+count+1 {
			want = old[j-1]
		}
		if got := *s.at(j); got != want {
			t.Fatalf("size %d head %d n %d: %s(%d,%d) left %v at %d, want %v",
				size, head, n, map[bool]string{true: "moveDown", false: "moveUp"}[down], from, count, got, j, want)
		}
	}

	touched := map[int]bool{}
	mark := func(j int) { touched[(head+j)&(size-1)] = true }
	for j := 0; j < n; j++ {
		mark(j)
	}
	if down {
		for j := -1; j < from+count-1; j++ {
			mark(j)
		}
	} else {
		for j := from + 1; j < from+count+1; j++ {
			mark(j)
		}
	}
	for p, l := range s.buf {
		if !touched[p] && l != oldBuf[p] {
			t.Fatalf("size %d head %d n %d: slot %d outside the moved run changed %v -> %v",
				size, head, n, p, oldBuf[p], l)
		}
	}
}

// TestMoveRuns covers both shift helpers at every window position of a small
// ring, so every wrap case of the ring is exercised.
func TestMoveRuns(t *testing.T) {
	for _, size := range []int{8, 16} {
		for head := 0; head < size; head++ {
			for n := 0; n <= size; n++ {
				for from := 0; from <= n; from++ {
					for count := 0; count <= n-from; count++ {
						// A shift into a slot of another level is never done:
						// inserts grow the ring first.
						if from > 0 || n < size {
							checkShift(t, size, head, n, from, count, true)
						}
						if from+count < n || n < size {
							checkShift(t, size, head, n, from, count, false)
						}
					}
				}
			}
		}
	}
}

// TestSetRemoveEveryPosition inserts and removes a level at every index of
// every window position of a small ring and compares with a slice model.
func TestSetRemoveEveryPosition(t *testing.T) {
	const size = 8
	for head := 0; head < size; head++ {
		for n := 0; n < size; n++ {
			for i := 0; i <= n; i++ {
				s := newRingSide(size, head, n)
				want := levelsOf(s)
				l := level{key: int64(10*i - 5), quantity: 99}
				s.set(l.key, l.quantity)
				checkRing(t, s)
				want = append(want[:i], append([]level{l}, want[i:]...)...)
				if got := levelsOf(s); fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("head %d n %d: set at %d\n got %v\nwant %v", head, n, i, got, want)
				}
			}
			for i := 0; i < n; i++ {
				s := newRingSide(size, head, n)
				want := levelsOf(s)
				s.remove(want[i].key)
				checkRing(t, s)
				want = append(want[:i], want[i+1:]...)
				if got := levelsOf(s); fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("head %d n %d: remove at %d\n got %v\nwant %v", head, n, i, got, want)
				}
			}
		}
	}
}

// TestSetGrowsFullRing inserts into a full ring, which must grow first.
func TestSetGrowsFullRing(t *testing.T) {
	for _, size := range []int{8, 16} {
		for head := 0; head < size; head++ {
			s := newRingSide(size, head, size)
			want := levelsOf(s)
			l := level{key: 1_000_000, quantity: 1}
			s.set(l.key, l.quantity)
			checkRing(t, s)
			if len(s.buf) <= size {
				t.Fatalf("ring did not grow: %d", len(s.buf))
			}
			if head > 0 && s.head != 0 {
				t.Fatalf("head %d after growth, want 0", s.head)
			}
			want = append(want, l)
			if got := levelsOf(s); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("head %d: got %v, want %v", head, got, want)
			}
		}
	}
}

// TestReplaceFromWrapsAndGrows replaces the best levels of every window
// position, with and without a wrap and with and without growth.
func TestReplaceFromWrapsAndGrows(t *testing.T) {
	for _, size := range []int{8, 16} {
		for head := 0; head < size; head++ {
			for n := 0; n <= size; n++ {
				for drop := 0; drop <= n; drop++ {
					for k := 0; k <= 2*size; k++ {
						s := newRingSide(size, head, n)
						want := levelsOf(s)[:drop]
						snap := make([]level, k)
						for m := range snap {
							snap[m] = level{key: int64(10 * (drop + m)), quantity: float64(m + 1)}
						}
						s.replaceFrom(int64(10*drop), snap)
						checkRing(t, s)
						want = append(want, snap...)
						if got := levelsOf(s); fmt.Sprint(got) != fmt.Sprint(want) {
							t.Fatalf("head %d n %d: replaceFrom(%d, %d levels)\n got %v\nwant %v",
								head, n, 10*drop, k, got, want)
						}
					}
				}
			}
		}
	}
}

// TestTrimKeepsBestLevels covers trim over every window position.
func TestTrimKeepsBestLevels(t *testing.T) {
	for _, size := range []int{8, 16} {
		for head := 0; head < size; head++ {
			for n := 0; n <= size; n++ {
				for maxDepth := -1; maxDepth <= n+1; maxDepth++ {
					s := newRingSide(size, head, n)
					want := levelsOf(s)
					if maxDepth > 0 && len(want) > maxDepth {
						want = want[len(want)-maxDepth:]
					}
					s.trim(maxDepth)
					checkRing(t, s)
					if got := levelsOf(s); fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("head %d n %d: trim(%d)\n got %v\nwant %v", head, n, maxDepth, got, want)
					}
					if len(want) == 0 {
						if s.best() != nil {
							t.Fatalf("head %d n %d: trim(%d) left a best level", head, n, maxDepth)
						}
						continue
					}
					if best, wantBest := s.best(), want[len(want)-1]; *best != wantBest {
						t.Fatalf("head %d n %d: trim(%d) best %v, want %v", head, n, maxDepth, *best, wantBest)
					}
				}
			}
		}
	}
}
