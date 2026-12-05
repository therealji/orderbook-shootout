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
}

func emptyLocation() OrderLocation {
	return OrderLocation{Price: -1, Index: -1}
}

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

func (b *OrderBook) AddOrder(order *Order) {
	if order.Price < 0 || int64(order.Price) >= int64(MaxPrice) {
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

func (b *OrderBook) CancelOrder(orderID OrderID) {
	loc, ok := b.idToLocation.Find(uint64(orderID))
	if !ok {
		return
	}
	if loc.Price < 0 || int64(loc.Price) >= int64(MaxPrice) {
		return
	}
	slot := loc.Index
	if slot < 0 {
		return
	}

	priceIdx := int(loc.Price)
	slotIdx := int(slot)
	found := false

	{
		level := &b.bids[priceIdx]
		if slotIdx < len(level.Orders) &&
			level.Orders[slotIdx].ID == orderID &&
			level.Orders[slotIdx].Active {
			empty := unlinkAndFree(level, slot)
			if empty {
				clearLevelStorage(level)
				b.bidMask.Clear(uint64(priceIdx))
				if loc.Price == b.bestBid {
					p := b.bidMask.FindFirstSetDown(MaxPrice)
					if p >= MaxPrice {
						b.bestBid = 0
					} else {
						b.bestBid = Price(p)
					}
				}
			}
			found = true
		}
	}

	if !found {
		level := &b.asks[priceIdx]
		if slotIdx < len(level.Orders) &&
			level.Orders[slotIdx].ID == orderID &&
			level.Orders[slotIdx].Active {
			empty := unlinkAndFree(level, slot)
			if empty {
				clearLevelStorage(level)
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
			found = true
		}
	}

	if found {
		b.idToLocation.Erase(uint64(orderID))
	}
}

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

func (b *OrderBook) PrintBook() {
	count := 0
	for _, lvl := range b.bids {
		count += int(lvl.ActiveCount)
	}
	for _, lvl := range b.asks {
		count += int(lvl.ActiveCount)
	}
	fmt.Printf("OrderBook Active Orders: %d\n", count)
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
