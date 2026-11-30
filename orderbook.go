// Package orderbook keeps the bid and ask levels of one market, best price
// first, for depth reads and incremental updates.
//
// Prices are held in integer units of 10^-decimals: a price the book's scale
// cannot hold exactly is refused with ErrPriceNotRepresentable. A quantity is
// either zero, which removes the level, or positive and finite: any other
// quantity (negative, NaN or ±Inf) is refused with ErrInvalidQuantity and
// leaves the book unchanged. v0.1.1 stored such a quantity and returned nil;
// CHANGELOG.md lists that change and the two edge cases where v0.1.1 had a bug.
package orderbook

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
)

// DefaultPriceDecimals is the price scale of NewOrderBook: 1e-8.
const DefaultPriceDecimals = 8

// MaxPriceDecimals is the finest price scale a book takes.
const MaxPriceDecimals = 18

// ErrPriceNotRepresentable is returned for a price the book's scale cannot hold exactly.
var ErrPriceNotRepresentable = errors.New("orderbook: price not representable at the book's scale")

// ErrInvalidQuantity is returned for a quantity that is negative, NaN or ±Inf.
var ErrInvalidQuantity = errors.New("orderbook: invalid quantity")

type Order struct {
	Price     float64
	Quantity  float64
	Timestamp int64
}

// level is one price level of a side. key is the price in units of
// 10^-decimals, negated on the ask side, so that on both sides a larger key is
// a better price.
type level struct {
	key      int64
	quantity float64
}

// side holds the levels of one side sorted by ascending key: the worst price
// first, the best price last.
//
// The levels are a window of the ring buffer buf: level j, counting from the
// worst, is buf[(head+j)&(len(buf)-1)], where len(buf) is a power of two.
// Trimming the worst levels only moves head, and an insert or a removal moves
// the shorter run of levels next to its price, so an update never copies the
// whole side and nothing ever compacts it.
type side struct {
	buf  []level
	head int // buf index of the worst level
	n    int // number of levels
}

// mask is the ring's wrap mask: len(buf) is a power of two.
func (s *side) mask() int { return len(s.buf) - 1 }

func (s *side) len() int { return s.n }

// at returns the level at index j, 0 <= j < n, counting from the worst price.
func (s *side) at(j int) *level { return &s.buf[(s.head+j)&s.mask()] }

// grow makes room for at least need levels, moving the levels to the start of
// a larger buffer.
func (s *side) grow(need int) {
	size := 128
	if len(s.buf) > 0 {
		size = 2 * len(s.buf)
	}
	for size < need {
		size *= 2
	}
	buf := make([]level, size)
	for j := range s.n {
		buf[j] = *s.at(j)
	}
	s.buf, s.head = buf, 0
}

// search returns the index of the first level whose key is >= key and whether
// that level has exactly this key.
func (s *side) search(key int64) (int, bool) {
	m := s.mask()
	lo, hi := 0, s.n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s.buf[(s.head+mid)&m].key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, lo < s.n && s.buf[(s.head+lo)&m].key == key
}

// find returns a copy of the level at key, or nil. It is a copy because any
// later change may move the levels within buf.
func (s *side) find(key int64) *level {
	if i, ok := s.search(key); ok {
		l := *s.at(i)
		return &l
	}
	return nil
}

// set stores quantity at key, inserting the level if it is new.
func (s *side) set(key int64, quantity float64) {
	i, ok := s.search(key)
	if ok {
		s.at(i).quantity = quantity
		return
	}
	if s.n == len(s.buf) {
		s.grow(s.n + 1)
	}
	m := s.mask()
	if i <= s.n-i {
		// The levels before the new one are the shorter run: move them one
		// place towards the free slot before the window.
		s.moveDown(0, i)
		s.head = (s.head - 1) & m
	} else {
		s.moveUp(i, s.n-i)
	}
	s.buf[(s.head+i)&m] = level{key: key, quantity: quantity}
	s.n++
}

// remove deletes the level at key, if there is one.
func (s *side) remove(key int64) {
	i, ok := s.search(key)
	if !ok {
		return
	}
	if i < s.n-i {
		// The levels before the removed one are the shorter run: move them one
		// place towards the best prices, over the removed level.
		s.moveUp(0, i)
		s.head = (s.head + 1) & s.mask()
	} else {
		s.moveDown(i+1, s.n-i-1)
	}
	s.n--
}

// moveDown moves the count levels at indexes [from, from+count) one place
// towards the worst prices, to [from-1, from+count-1). The level at from-1
// holds either the free slot before the window or the level being removed, so
// no level worth keeping is overwritten.
func (s *side) moveDown(from, count int) {
	capb, m := len(s.buf), s.mask()
	for done := 0; done < count; {
		p := (s.head + from + done) & m // buf index of the run's first level
		c := min(count-done, capb-p)    // levels up to the end of buf
		if p == 0 {
			// The run starts at buf[0], so its levels move to buf[m] and
			// buf[0:], the level at buf[0] going last.
			last := s.buf[0]
			copy(s.buf[0:c-1], s.buf[1:c])
			s.buf[m] = last
		} else {
			copy(s.buf[p-1:p-1+c], s.buf[p:p+c])
		}
		done += c
	}
}

// moveUp moves the count levels at indexes [from, from+count) one place
// towards the best prices, to [from+1, from+count+1). The level at
// from+count holds either the free slot after the window or the level being
// removed, so no level worth keeping is overwritten.
func (s *side) moveUp(from, count int) {
	if count == 0 {
		return
	}
	capb, m := len(s.buf), s.mask()
	p := (s.head + from) & m // buf index of the run's first level
	c := min(count, capb-p)  // levels up to the end of buf
	if rest := count - c; rest > 0 {
		// The run wraps: its tail at buf[0:rest] moves first, so that its
		// levels still move from the highest one down.
		copy(s.buf[1:1+rest], s.buf[0:rest])
	}
	if p+c < capb {
		copy(s.buf[p+1:p+1+c], s.buf[p:p+c])
		return
	}
	// The run ends at buf[m], so its last level moves to buf[0], past the
	// wrapped tail already moved above.
	last := s.buf[m]
	copy(s.buf[p+1:capb], s.buf[p:m])
	s.buf[0] = last
}

// best returns the best level, or nil when the side is empty.
func (s *side) best() *level {
	if s.n == 0 {
		return nil
	}
	return s.at(s.n - 1)
}

// popBest removes the best level.
func (s *side) popBest() {
	if s.n > 0 {
		s.n--
	}
}

// trim keeps the maxDepth best levels; maxDepth <= 0 means no limit.
func (s *side) trim(maxDepth int) {
	if maxDepth > 0 && s.n > maxDepth {
		s.head = (s.head + s.n - maxDepth) & s.mask()
		s.n = maxDepth
	}
}

// replaceFrom drops every level with key >= from and appends snap, which must
// be sorted by ascending key, with unique keys all >= from.
func (s *side) replaceFrom(from int64, snap []level) {
	i, _ := s.search(from)
	s.n = i
	s.append(snap)
}

// append adds levels that are sorted by key and above every level of the side.
func (s *side) append(levels []level) {
	if len(levels) == 0 {
		return
	}
	if s.n+len(levels) > len(s.buf) {
		s.grow(s.n + len(levels))
	}
	capb, m := len(s.buf), s.mask()
	p := (s.head + s.n) & m
	c := min(len(levels), capb-p)
	copy(s.buf[p:p+c], levels[:c])
	if c < len(levels) {
		copy(s.buf, levels[c:])
	}
	s.n += len(levels)
}

func (s *side) clear() {
	s.n, s.head = 0, 0
}

type OrderBook struct {
	maxDepth int
	decimals int     // prices are held in units of 10^-decimals
	scale    float64 // 10^decimals

	mu      sync.RWMutex
	bids    side // key = price
	asks    side // key = -price
	version uint64

	// snapBuf holds the sorted levels of the snapshot side being applied. It
	// is allocated by the first snapshot, so a book fed by deltas only does
	// not pay for it.
	snapBuf []level
}

// NewOrderBookWithDecimals returns a book whose prices are held in units of 10^-decimals.
// Prices are held exactly while price*10^decimals stays below 2^53; larger ones are refused.
func NewOrderBookWithDecimals(maxDepth, decimals int) (*OrderBook, error) {
	if decimals < 0 || decimals > MaxPriceDecimals {
		return nil, fmt.Errorf("orderbook: price decimals %d outside 0..%d", decimals, MaxPriceDecimals)
	}
	// The ring buffer holds twice the depth rounded up to a power of two: room
	// for a full book plus a burst of inserts, so an ordinary delta does not
	// grow it.
	size := 128
	for maxDepth > 0 && size < 2*min(maxDepth, 1<<16)+2 {
		size *= 2
	}
	return &OrderBook{
		maxDepth: maxDepth,
		decimals: decimals,
		scale:    math.Pow10(decimals),
		bids:     side{buf: make([]level, size)},
		asks:     side{buf: make([]level, size)},
	}, nil
}

// NewOrderBook returns a book that uses DefaultPriceDecimals.
func NewOrderBook(maxDepth int) *OrderBook {
	ob, _ := NewOrderBookWithDecimals(maxDepth, DefaultPriceDecimals)
	return ob
}

// toInt64 converts a price to the book's integer units.
func (ob *OrderBook) toInt64(f float64) int64 {
	return int64(math.Round(f * ob.scale))
}

// toFloat64 converts the book's integer units back to a price.
func (ob *OrderBook) toFloat64(i int64) float64 {
	return float64(i) / ob.scale
}

func (ob *OrderBook) bidKey(price float64) int64 { return ob.toInt64(price) }
func (ob *OrderBook) askKey(price float64) int64 { return -ob.toInt64(price) }

// checkPrice reports whether f is held exactly at the book's scale: the
// quantization error must be within float64's own resolution of f*scale, and
// f*scale must stay below 2^53, where float64 steps by 1 or more and an
// inexact price would look integral.
func (ob *OrderBook) checkPrice(f float64) error {
	x := f * ob.scale
	if math.IsNaN(x) || math.IsInf(x, 0) || math.Abs(x) >= 0x1p53 {
		return fmt.Errorf("%w: %v at %d decimals (out of range)", ErrPriceNotRepresentable, f, ob.decimals)
	}
	if e := math.Abs(x - math.Round(x)); e > max(1e-6, math.Abs(x)*0x1p-50) {
		return fmt.Errorf("%w: %v at %d decimals", ErrPriceNotRepresentable, f, ob.decimals)
	}
	return nil
}

// checkQuantity accepts zero (a removal) and positive finite quantities.
func checkQuantity(q float64) error {
	if !(q >= 0) || math.IsInf(q, 0) {
		return fmt.Errorf("%w: %v", ErrInvalidQuantity, q)
	}
	return nil
}

// checkOrders returns the first price of asks or bids that the book's scale
// cannot hold, including levels with zero quantity, and only then the first
// invalid quantity: a bad price takes precedence over a bad quantity, as
// v0.1.1 checked prices alone.
func (ob *OrderBook) checkOrders(asks, bids []Order) error {
	for _, orders := range [2][]Order{asks, bids} {
		for _, order := range orders {
			if err := ob.checkPrice(order.Price); err != nil {
				return err
			}
		}
	}
	for _, orders := range [2][]Order{asks, bids} {
		for _, order := range orders {
			if err := checkQuantity(order.Quantity); err != nil {
				return err
			}
		}
	}
	return nil
}

// PriceDecimals returns the number of decimals the book holds prices at.
func (ob *OrderBook) PriceDecimals() int {
	return ob.decimals
}

// UpdateSnapshot replaces the price levels covered by the snapshot. It returns
// ErrPriceNotRepresentable (wrapped) and leaves the book unchanged when a
// price is finer than the book's scale or price*10^decimals reaches 2^53,
// and ErrInvalidQuantity (wrapped) when a quantity is negative, NaN or
// ±Inf. A bad price is reported before a bad quantity.
func (ob *OrderBook) UpdateSnapshot(asks, bids []Order) error {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	if err := ob.checkOrders(asks, bids); err != nil {
		return err
	}

	// A depth-limited snapshot is authoritative from the touch down to its
	// last level: levels in that range missing from the snapshot no longer
	// exist and are removed. Levels beyond the snapshot's range are kept.
	ob.applySnapshotSide(&ob.bids, bids, ob.bidKey)
	ob.applySnapshotSide(&ob.asks, asks, ob.askKey)

	// A crossed snapshot keeps its asks and drops the bids at or above the
	// best ask.
	if ask := ob.asks.best(); ask != nil {
		for bid := ob.bids.best(); bid != nil && bid.key >= -ask.key; bid = ob.bids.best() {
			ob.bids.popBest()
		}
	}

	ob.bids.trim(ob.maxDepth)
	ob.asks.trim(ob.maxDepth)
	atomic.AddUint64(&ob.version, 1)
	return nil
}

// applySnapshotSide replaces the levels of s from the snapshot's worst price
// to the touch with the snapshot's non-zero levels. When a price is listed
// more than once its last non-zero quantity wins.
func (ob *OrderBook) applySnapshotSide(s *side, orders []Order, key func(float64) int64) {
	if len(orders) == 0 {
		return
	}
	from := key(orders[0].Price)
	buf := ob.snapBuf[:0]
	for _, o := range orders {
		k := key(o.Price)
		from = min(from, k)
		if o.Quantity > 0 {
			buf = append(buf, level{key: k, quantity: o.Quantity})
		}
	}
	slices.SortStableFunc(buf, func(a, b level) int { return cmp.Compare(a.key, b.key) })
	// Keep the last of each run of equal keys.
	n := 0
	for i := range buf {
		if i+1 < len(buf) && buf[i+1].key == buf[i].key {
			continue
		}
		buf[n] = buf[i]
		n++
	}
	buf = buf[:n]
	s.replaceFrom(from, buf)
	ob.snapBuf = buf
}

// UpdateDelta applies incremental level updates. It returns
// ErrPriceNotRepresentable (wrapped) and leaves the book unchanged when a
// price is finer than the book's scale or price*10^decimals reaches 2^53,
// and ErrInvalidQuantity (wrapped) when a quantity is negative, NaN or
// ±Inf. A bad price is reported before a bad quantity.
func (ob *OrderBook) UpdateDelta(asks, bids []Order) error {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	if err := ob.checkOrders(asks, bids); err != nil {
		return err
	}

	for _, o := range bids {
		ob.updateSide(&ob.bids, ob.bidKey(o.Price), o.Quantity)
	}
	for _, o := range asks {
		ob.updateSide(&ob.asks, ob.askKey(o.Price), o.Quantity)
	}

	ob.bids.trim(ob.maxDepth)
	ob.asks.trim(ob.maxDepth)
	atomic.AddUint64(&ob.version, 1)
	return nil
}

func (ob *OrderBook) updateSide(s *side, key int64, quantity float64) {
	if quantity == 0 {
		s.remove(key)
	} else {
		s.set(key, quantity)
	}
}

func (ob *OrderBook) removeBid(price float64) { ob.bids.remove(ob.bidKey(price)) }
func (ob *OrderBook) removeAsk(price float64) { ob.asks.remove(ob.askKey(price)) }

// findBid and findAsk look a level up by its price in the book's integer units.
func (ob *OrderBook) findBid(priceInt int64) *level { return ob.bids.find(priceInt) }
func (ob *OrderBook) findAsk(priceInt int64) *level { return ob.asks.find(-priceInt) }

func (ob *OrderBook) GetBestBid() (price float64, quantity float64, ok bool) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	b := ob.bids.best()
	if b == nil {
		return 0, 0, false
	}
	return ob.toFloat64(b.key), b.quantity, true
}

func (ob *OrderBook) GetBestAsk() (price float64, quantity float64, ok bool) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	a := ob.asks.best()
	if a == nil {
		return 0, 0, false
	}
	return ob.toFloat64(-a.key), a.quantity, true
}

// GetDepth returns up to levels levels of each side, best price first.
func (ob *OrderBook) GetDepth(levels int) (asks, bids []Order) {
	if levels <= 0 {
		// v0.1.1 returned empty slices for 0 and panicked on a negative
		// depth; the current book returns empty slices for both.
		return []Order{}, []Order{}
	}
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	bids = make([]Order, 0, min(levels, ob.bids.len()))
	asks = make([]Order, 0, min(levels, ob.asks.len()))
	for i := ob.bids.n - 1; i >= 0 && len(bids) < levels; i-- {
		l := ob.bids.at(i)
		bids = append(bids, Order{Price: ob.toFloat64(l.key), Quantity: l.quantity})
	}
	for i := ob.asks.n - 1; i >= 0 && len(asks) < levels; i-- {
		l := ob.asks.at(i)
		asks = append(asks, Order{Price: ob.toFloat64(-l.key), Quantity: l.quantity})
	}
	return asks, bids
}

func (ob *OrderBook) GetMid() (mid float64, ok bool) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	b, a := ob.bids.best(), ob.asks.best()
	if b == nil || a == nil {
		return 0, false
	}
	return ob.toFloat64(b.key-a.key) / 2, true
}

func (ob *OrderBook) GetSpread() (spread float64, ok bool) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	b, a := ob.bids.best(), ob.asks.best()
	if b == nil || a == nil {
		return 0, false
	}
	return ob.toFloat64(-a.key - b.key), true
}

func (ob *OrderBook) GetVersion() uint64 {
	return atomic.LoadUint64(&ob.version)
}

func (ob *OrderBook) Clear() {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	ob.bids.clear()
	ob.asks.clear()
	atomic.AddUint64(&ob.version, 1)
}

func (ob *OrderBook) IsEmpty() bool {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	return ob.bids.len() == 0 && ob.asks.len() == 0
}
