package matchingengine

import "fmt"

const (
	MaxPrice = 100_000
	// Reserve enough hash-map capacity for ~1M concurrent live orders per
	// book. Beyond that the map rehashes (doubling). Memory tracks live
	// state, not historical max ID.
	IDMapReserve = 1_000_000
)

type OrderLocation struct {
	Price Price
	Index int32
	// Side lets the cancel-by-id path go straight to the right level
	// instead of probing both sides (production semantics).
	Side OrderSide
}

func emptyLocation() OrderLocation {
	return OrderLocation{Price: -1, Index: -1}
}

// CancelResult mirrors production's cancel contract.
type CancelResult uint8

const (
	CancelOK             CancelResult = 0
	CancelUnknownOrderID CancelResult = 1
	CancelWrongAccount   CancelResult = 2
)

// PriceLevel is the per-price slot pool. Active orders are linked in FIFO
// order via (Prev, Next). Inactive (freed) slots form a singly-linked free
// list via Next, headed by FreeHead. When the level fully empties, the
// slice is cleared and the slot pointers reset to -1.
type PriceLevel struct {
	Orders      []Order
	ActiveCount int32
	HeadSlot    int32
	TailSlot    int32
	FreeHead    int32
}

type OrderBook struct {
	bids         []PriceLevel
	asks         []PriceLevel
	bidMask      *PriceBitset
	askMask      *PriceBitset
	bestBid      Price
	bestAsk      Price
	idToLocation *IdLocationMap
}

func NewOrderBook() *OrderBook {
	ob := &OrderBook{
		bids:         make([]PriceLevel, MaxPrice),
		asks:         make([]PriceLevel, MaxPrice),
		bidMask:      NewPriceBitset(MaxPrice),
		askMask:      NewPriceBitset(MaxPrice),
		bestBid:      0,
		bestAsk:      -1,
		idToLocation: NewIdLocationMap(),
	}
	for i := range ob.bids {
		ob.bids[i].HeadSlot = -1
		ob.bids[i].TailSlot = -1
		ob.bids[i].FreeHead = -1
	}
	for i := range ob.asks {
		ob.asks[i].HeadSlot = -1
		ob.asks[i].TailSlot = -1
		ob.asks[i].FreeHead = -1
	}
	ob.idToLocation.Reserve(IDMapReserve)
	return ob
}

func (b *OrderBook) Bids() []PriceLevel    { return b.bids }
func (b *OrderBook) Asks() []PriceLevel    { return b.asks }
func (b *OrderBook) BidMask() *PriceBitset { return b.bidMask }
func (b *OrderBook) AskMask() *PriceBitset { return b.askMask }
func (b *OrderBook) BestBid() Price        { return b.bestBid }
func (b *OrderBook) BestAsk() Price        { return b.bestAsk }

func (b *OrderBook) Level(price Price, side OrderSide) *PriceLevel {
	if side == Buy {
		return &b.bids[price]
	}
	return &b.asks[price]
}

// AddOrder rests `order` at the tail of its price level's FIFO queue. It does
// no matching. Orders with a price outside 1..MaxPrice-1 or a zero quantity
// are silently ignored (price 0 is reserved: it doubles as the "no bids"
// sentinel, and Match rejects it too).
//
// order.ID must be unique among the orders currently live in this book. This
// is NOT checked: resting a second live order under an id that is already
// live overwrites the id->location entry, so cancel-by-id then reaches only
// the newer order and the entry is erased when either copy fills.
func (b *OrderBook) AddOrder(order *Order) {
	if order.Price <= 0 || int64(order.Price) >= int64(MaxPrice) {
		return
	}
	if order.Quantity == 0 {
		return
	}

	isBid := order.Side == Buy
	var level *PriceLevel
	if isBid {
		level = &b.bids[order.Price]
	} else {
		level = &b.asks[order.Price]
	}

	// Allocate a slot: prefer reusing a freed one to keep the slice bounded.
	var slot int32
	if level.FreeHead >= 0 {
		slot = level.FreeHead
		level.FreeHead = level.Orders[slot].Next
		level.Orders[slot] = *order
	} else {
		slot = int32(len(level.Orders))
		level.Orders = append(level.Orders, *order)
	}

	// Link the new slot at the tail of the active FIFO queue.
	placed := &level.Orders[slot]
	placed.Active = true
	placed.Prev = level.TailSlot
	placed.Next = -1
	if level.TailSlot >= 0 {
		level.Orders[level.TailSlot].Next = slot
	} else {
		level.HeadSlot = slot
	}
	level.TailSlot = slot
	level.ActiveCount++

	b.idToLocation.InsertOrAssign(uint64(order.ID), OrderLocation{
		Price: order.Price,
		Index: slot,
		Side:  order.Side,
	})

	if isBid {
		b.bidMask.Set(uint64(order.Price))
		if order.Price > b.bestBid {
			b.bestBid = order.Price
		}
	} else {
		b.askMask.Set(uint64(order.Price))
		if b.bestAsk == -1 || order.Price < b.bestAsk {
			b.bestAsk = order.Price
		}
	}
}

// CancelOrder cancels by (account, id), enforcing account ownership —
// production semantics: CancelUnknownOrderID for unknown/dead ids,
// CancelWrongAccount when the id belongs to someone else, CancelOK on
// success. The stored side routes the cancel straight to the right level.
func (b *OrderBook) CancelOrder(account AccountID, orderID OrderID) CancelResult {
	loc, ok := b.idToLocation.Find(uint64(orderID))
	if !ok {
		return CancelUnknownOrderID
	}
	if loc.Price < 0 || int64(loc.Price) >= int64(MaxPrice) {
		return CancelUnknownOrderID
	}
	slot := loc.Index
	if slot < 0 {
		return CancelUnknownOrderID
	}

	priceIdx := int(loc.Price)
	slotIdx := int(slot)

	var level *PriceLevel
	if loc.Side == Buy {
		level = &b.bids[priceIdx]
	} else {
		level = &b.asks[priceIdx]
	}
	if slotIdx >= len(level.Orders) {
		return CancelUnknownOrderID
	}
	o := &level.Orders[slotIdx]
	if o.ID != orderID || !o.Active {
		return CancelUnknownOrderID
	}
	if o.AccountID != account {
		return CancelWrongAccount
	}

	empty := unlinkAndFree(level, slot)
	if empty {
		clearLevelStorage(level)
		if loc.Side == Buy {
			b.bidMask.Clear(uint64(priceIdx))
			if loc.Price == b.bestBid {
				p := b.bidMask.FindFirstSetDown(MaxPrice - 1)
				if p >= MaxPrice {
					b.bestBid = 0
				} else {
					b.bestBid = Price(p)
				}
			}
		} else {
			b.askMask.Clear(uint64(priceIdx))
			if loc.Price == b.bestAsk {
				p := b.askMask.FindFirstSet(0)
				if p >= MaxPrice {
					b.bestAsk = -1
				} else {
					b.bestAsk = Price(p)
				}
			}
		}
	}

	b.idToLocation.Erase(uint64(orderID))
	return CancelOK
}

// LevelQuantity aggregates remaining quantity of all active orders at one
// (side, price) level. Returns 0 for an empty / out-of-range level.
func (b *OrderBook) LevelQuantity(side OrderSide, price Price) Quantity {
	if price < 0 || int64(price) >= int64(MaxPrice) {
		return 0
	}
	var level *PriceLevel
	if side == Buy {
		level = &b.bids[price]
	} else {
		level = &b.asks[price]
	}
	var sum Quantity
	s := level.HeadSlot
	for s >= 0 {
		o := &level.Orders[s]
		if o.Active {
			sum += o.Quantity
		}
		s = o.Next
	}
	return sum
}

// ForEachActiveOrder iterates every active order across both sides, in
// (price, slot) order, bids first.
func (b *OrderBook) ForEachActiveOrder(fn func(o *Order, side OrderSide)) {
	for p := range b.bids {
		level := &b.bids[p]
		if level.ActiveCount == 0 {
			continue
		}
		s := level.HeadSlot
		for s >= 0 {
			o := &level.Orders[s]
			if o.Active {
				fn(o, Buy)
			}
			s = o.Next
		}
	}
	for p := range b.asks {
		level := &b.asks[p]
		if level.ActiveCount == 0 {
			continue
		}
		s := level.HeadSlot
		for s >= 0 {
			o := &level.Orders[s]
			if o.Active {
				fn(o, Sell)
			}
			s = o.Next
		}
	}
}

// ActiveOrderCount is the number of live orders across both sides.
func (b *OrderBook) ActiveOrderCount() int { return b.idToLocation.Size() }

func (b *OrderBook) Reset() {
	for i := range b.bids {
		b.bids[i].Orders = b.bids[i].Orders[:0]
		b.bids[i].ActiveCount = 0
		b.bids[i].HeadSlot = -1
		b.bids[i].TailSlot = -1
		b.bids[i].FreeHead = -1
	}
	for i := range b.asks {
		b.asks[i].Orders = b.asks[i].Orders[:0]
		b.asks[i].ActiveCount = 0
		b.asks[i].HeadSlot = -1
		b.asks[i].TailSlot = -1
		b.asks[i].FreeHead = -1
	}
	b.bidMask.ClearAll()
	b.askMask.ClearAll()
	b.bestBid = 0
	b.bestAsk = -1
	b.idToLocation.Clear()
}

// levelActiveCount sums ActiveCount over every price level on both sides.
func (b *OrderBook) levelActiveCount() int {
	count := 0
	for i := range b.bids {
		count += int(b.bids[i].ActiveCount)
	}
	for i := range b.asks {
		count += int(b.asks[i].ActiveCount)
	}
	return count
}

func (b *OrderBook) PrintBook() {
	fmt.Printf("OrderBook Active Orders: %d\n", b.levelActiveCount())
}

// unlinkAndFree removes the slot from the active doubly-linked list and
// pushes it onto the free list. Returns true if the level just became empty.
func unlinkAndFree(level *PriceLevel, slot int32) bool {
	slotIdx := int(slot)
	prev := level.Orders[slotIdx].Prev
	next := level.Orders[slotIdx].Next
	if prev >= 0 {
		level.Orders[prev].Next = next
	} else {
		level.HeadSlot = next
	}
	if next >= 0 {
		level.Orders[next].Prev = prev
	} else {
		level.TailSlot = prev
	}
	o := &level.Orders[slotIdx]
	o.Active = false
	o.Next = level.FreeHead
	o.Prev = -1
	level.FreeHead = slot
	level.ActiveCount--
	return level.ActiveCount == 0
}

func clearLevelStorage(level *PriceLevel) {
	level.Orders = level.Orders[:0]
	level.HeadSlot = -1
	level.TailSlot = -1
	level.FreeHead = -1
}
