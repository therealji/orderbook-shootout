package matchingengine

// Synchronous matching-semantics tests, ported from the production
// engine's suites (order book / basic / TIF / STP / maxCost / property).
// These drive OrderBook + StandardMatchingStrategy directly — no
// Exchange goroutines — so every assertion is deterministic.

import (
	"math/rand"
	"testing"
)

const testSym = int32(1)

func limitBuy(id OrderID, acct AccountID, p Price, q Quantity) Order {
	return NewOrder(id, acct, testSym, Buy, Limit, p, q)
}

func limitSell(id OrderID, acct AccountID, p Price, q Quantity) Order {
	return NewOrder(id, acct, testSym, Sell, Limit, p, q)
}

func marketBuy(id OrderID, acct AccountID, q Quantity, maxCost int64) Order {
	return NewOrderTif(id, acct, testSym, Buy, Market, 0, q, IOC, maxCost)
}

func tifOrd(id OrderID, acct AccountID, side OrderSide, p Price, q Quantity, tif TimeInForce) Order {
	return NewOrderTif(id, acct, testSym, side, Limit, p, q, tif, 0)
}

// ─── OrderBook unit tests (add/cancel/iterate/reset, no matching) ──────

func TestBookConstructIsEmpty(t *testing.T) {
	b := NewOrderBook()
	if b.BestBid() != 0 || b.BestAsk() != -1 || b.ActiveOrderCount() != 0 {
		t.Fatalf("fresh book not empty: bid=%d ask=%d n=%d", b.BestBid(), b.BestAsk(), b.ActiveOrderCount())
	}
}

func TestBookAddBidUpdatesBestBid(t *testing.T) {
	b := NewOrderBook()
	o := limitBuy(1, 100, 5000, 10)
	b.AddOrder(&o)
	if b.BestBid() != 5000 || b.BestAsk() != -1 || b.ActiveOrderCount() != 1 {
		t.Fatalf("bid=%d ask=%d n=%d", b.BestBid(), b.BestAsk(), b.ActiveOrderCount())
	}
}

func TestBookAddAskUpdatesBestAsk(t *testing.T) {
	b := NewOrderBook()
	o := limitSell(1, 100, 5500, 7)
	b.AddOrder(&o)
	if b.BestBid() != 0 || b.BestAsk() != 5500 || b.ActiveOrderCount() != 1 {
		t.Fatalf("bid=%d ask=%d n=%d", b.BestBid(), b.BestAsk(), b.ActiveOrderCount())
	}
}

func TestBookMultipleBidsRetainBestAtHighestPrice(t *testing.T) {
	b := NewOrderBook()
	for _, c := range []struct {
		id   OrderID
		p    Price
		want Price
	}{{1, 4900, 4900}, {2, 5100, 5100}, {3, 5000, 5100}} {
		o := limitBuy(c.id, 100, c.p, 5)
		b.AddOrder(&o)
		if b.BestBid() != c.want {
			t.Fatalf("after add @%d: bestBid=%d want %d", c.p, b.BestBid(), c.want)
		}
	}
}

func TestBookMultipleAsksRetainBestAtLowestPrice(t *testing.T) {
	b := NewOrderBook()
	for _, c := range []struct {
		id   OrderID
		p    Price
		want Price
	}{{1, 5500, 5500}, {2, 5300, 5300}, {3, 5400, 5300}} {
		o := limitSell(c.id, 100, c.p, 5)
		b.AddOrder(&o)
		if b.BestAsk() != c.want {
			t.Fatalf("after add @%d: bestAsk=%d want %d", c.p, b.BestAsk(), c.want)
		}
	}
}

func TestBookRejectsInvalidPrice(t *testing.T) {
	b := NewOrderBook()
	for _, p := range []Price{-1, MaxPrice, MaxPrice + 5} {
		o := limitBuy(1, 100, p, 10)
		b.AddOrder(&o)
	}
	if b.ActiveOrderCount() != 0 {
		t.Fatalf("invalid-price orders entered the book: n=%d", b.ActiveOrderCount())
	}
}

// Price 0 is reserved (it is the "no bids" sentinel and Match rejects it):
// AddOrder must refuse it on both sides, which also removes the only way to
// rest an ask at 0 and make a capped Market BUY divide by the price.
func TestBookRejectsZeroPrice(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	bid := limitBuy(1, 100, 0, 10)
	ask := limitSell(2, 100, 0, 10)
	b.AddOrder(&bid)
	b.AddOrder(&ask)
	if b.ActiveOrderCount() != 0 || b.BestBid() != 0 || b.BestAsk() != -1 ||
		b.BidMask().Test(0) || b.AskMask().Test(0) ||
		b.LevelQuantity(Buy, 0) != 0 || b.LevelQuantity(Sell, 0) != 0 {
		t.Fatalf("price-0 orders entered the book: n=%d bid=%d ask=%d", b.ActiveOrderCount(), b.BestBid(), b.BestAsk())
	}
	var trades []Trade
	_, out := matchOne(t, b, s, marketBuy(3, 200, 5, 1000), &trades)
	if out != MatchRejectedMarketNoLiquidity || len(trades) != 0 {
		t.Fatalf("capped market buy after price-0 adds: out=%d trades=%d", out, len(trades))
	}
	// The lowest valid price still rests.
	one := limitSell(4, 100, 1, 10)
	b.AddOrder(&one)
	if b.ActiveOrderCount() != 1 || b.BestAsk() != 1 {
		t.Fatalf("price 1 rejected: n=%d ask=%d", b.ActiveOrderCount(), b.BestAsk())
	}
}

func TestBookRejectsZeroQuantity(t *testing.T) {
	b := NewOrderBook()
	o := limitBuy(1, 100, 5000, 0)
	b.AddOrder(&o)
	if b.ActiveOrderCount() != 0 {
		t.Fatal("zero-qty order entered the book")
	}
}

func TestBookCancelOwnedOrderReturnsOK(t *testing.T) {
	b := NewOrderBook()
	o := limitBuy(42, 100, 5000, 10)
	b.AddOrder(&o)
	if got := b.CancelOrder(100, 42); got != CancelOK {
		t.Fatalf("cancel = %d, want OK", got)
	}
	if b.ActiveOrderCount() != 0 || b.BestBid() != 0 {
		t.Fatalf("post-cancel: n=%d bestBid=%d", b.ActiveOrderCount(), b.BestBid())
	}
}

func TestBookCancelUnknownOrderRejects(t *testing.T) {
	b := NewOrderBook()
	if got := b.CancelOrder(100, 99); got != CancelUnknownOrderID {
		t.Fatalf("cancel = %d, want UnknownOrderID", got)
	}
}

func TestBookCancelFromWrongAccountRejects(t *testing.T) {
	b := NewOrderBook()
	o := limitBuy(42, 100, 5000, 10)
	b.AddOrder(&o)
	if got := b.CancelOrder(999, 42); got != CancelWrongAccount {
		t.Fatalf("cancel = %d, want WrongAccount", got)
	}
	if b.ActiveOrderCount() != 1 {
		t.Fatal("wrong-account cancel mutated the book")
	}
}

func TestBookCancelLastAskAtBestUpdatesBestAsk(t *testing.T) {
	b := NewOrderBook()
	o1 := limitSell(1, 100, 5500, 5)
	o2 := limitSell(2, 100, 5700, 5)
	b.AddOrder(&o1)
	b.AddOrder(&o2)
	b.CancelOrder(100, 1)
	if b.BestAsk() != 5700 {
		t.Fatalf("bestAsk=%d want 5700", b.BestAsk())
	}
}

func TestBookAddsAtSameLevelMaintainFifo(t *testing.T) {
	b := NewOrderBook()
	for i := OrderID(1); i <= 3; i++ {
		o := limitBuy(i, AccountID(i*100), 5000, Quantity(i))
		b.AddOrder(&o)
	}
	var ids []OrderID
	b.ForEachActiveOrder(func(o *Order, _ OrderSide) { ids = append(ids, o.ID) })
	if len(ids) != 3 || ids[0] != 1 || ids[1] != 2 || ids[2] != 3 {
		t.Fatalf("FIFO violated: %v", ids)
	}
}

func TestBookResetEmptiesEverything(t *testing.T) {
	b := NewOrderBook()
	o1 := limitBuy(1, 100, 5000, 10)
	o2 := limitSell(2, 100, 5500, 10)
	b.AddOrder(&o1)
	b.AddOrder(&o2)
	b.Reset()
	if b.ActiveOrderCount() != 0 || b.BestBid() != 0 || b.BestAsk() != -1 {
		t.Fatalf("post-reset: n=%d bid=%d ask=%d", b.ActiveOrderCount(), b.BestBid(), b.BestAsk())
	}
	o3 := limitBuy(3, 100, 5200, 5)
	b.AddOrder(&o3)
	if b.BestBid() != 5200 {
		t.Fatalf("post-reset re-add: bestBid=%d", b.BestBid())
	}
}

func TestBookAddCancelAddSameSlotReused(t *testing.T) {
	b := NewOrderBook()
	o1 := limitBuy(1, 100, 5000, 10)
	b.AddOrder(&o1)
	b.CancelOrder(100, 1)
	o2 := limitBuy(2, 100, 5000, 7)
	b.AddOrder(&o2)
	active := 0
	b.ForEachActiveOrder(func(*Order, OrderSide) { active++ })
	if active != 1 || b.ActiveOrderCount() != 1 {
		t.Fatalf("active=%d n=%d", active, b.ActiveOrderCount())
	}
}

func TestBookForEachActiveOrderSpansBothSides(t *testing.T) {
	b := NewOrderBook()
	o1 := limitBuy(1, 100, 5000, 1)
	o2 := limitSell(2, 200, 5500, 2)
	o3 := limitBuy(3, 300, 4800, 3)
	b.AddOrder(&o1)
	b.AddOrder(&o2)
	b.AddOrder(&o3)
	bids, asks := 0, 0
	b.ForEachActiveOrder(func(_ *Order, s OrderSide) {
		if s == Buy {
			bids++
		} else {
			asks++
		}
	})
	if bids != 2 || asks != 1 {
		t.Fatalf("bids=%d asks=%d", bids, asks)
	}
}

func TestBookBidsAreVisitedAscendingByPrice(t *testing.T) {
	b := NewOrderBook()
	for i, p := range []Price{4500, 4700, 4600} {
		o := limitBuy(OrderID(i+1), AccountID(i+1)*100, p, 1)
		b.AddOrder(&o)
	}
	var seen []Price
	b.ForEachActiveOrder(func(o *Order, s OrderSide) {
		if s == Buy {
			seen = append(seen, o.Price)
		}
	})
	if len(seen) != 3 || !(seen[0] < seen[1] && seen[1] < seen[2]) {
		t.Fatalf("not ascending: %v", seen)
	}
}

func TestBookLevelQuantityAggregatesActiveOrders(t *testing.T) {
	b := NewOrderBook()
	o1 := limitBuy(1, 100, 5000, 4)
	o2 := limitBuy(2, 200, 5000, 6)
	b.AddOrder(&o1)
	b.AddOrder(&o2)
	if got := b.LevelQuantity(Buy, 5000); got != 10 {
		t.Fatalf("levelQuantity=%d want 10", got)
	}
	if got := b.LevelQuantity(Sell, 5000); got != 0 {
		t.Fatalf("sell levelQuantity=%d want 0", got)
	}
	b.CancelOrder(100, 1)
	if got := b.LevelQuantity(Buy, 5000); got != 6 {
		t.Fatalf("post-cancel levelQuantity=%d want 6", got)
	}
}

// ─── Basic matching (limit + market) ────────────────────────────────────

func matchOne(t *testing.T, b *OrderBook, s *StandardMatchingStrategy, o Order, trades *[]Trade) (Order, MatchOutcome) {
	t.Helper()
	out := s.Match(b, &o, trades)
	return o, out
}

func TestMatchNoCrossLimitOrderRestsAndUpdatesBBO(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	o, out := matchOne(t, b, s, limitBuy(1, 100, 5000, 10), &trades)
	if out != MatchAcceptedRested || len(trades) != 0 || b.BestBid() != 5000 || o.Quantity != 10 || b.ActiveOrderCount() != 1 {
		t.Fatalf("out=%d trades=%d bid=%d q=%d n=%d", out, len(trades), b.BestBid(), o.Quantity, b.ActiveOrderCount())
	}
}

func TestMatchCrossingLimitFullyFillsAgainstResting(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5500, 10), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, limitBuy(2, 200, 5500, 10), &trades)
	if out != MatchAcceptedFullyFilled {
		t.Fatalf("out=%d want FullyFilled", out)
	}
	if len(trades) != 1 {
		t.Fatalf("trades=%d", len(trades))
	}
	tr := trades[0]
	if tr.SymbolID != testSym || tr.Price != 5500 || tr.Quantity != 10 ||
		tr.MakerOrderID != 1 || tr.TakerOrderID != 2 ||
		tr.MakerAccount != 100 || tr.TakerAccount != 200 || tr.MakerSide != Sell {
		t.Fatalf("trade fields wrong: %+v", tr)
	}
	if b.BestAsk() != -1 || b.ActiveOrderCount() != 0 {
		t.Fatalf("ask=%d n=%d", b.BestAsk(), b.ActiveOrderCount())
	}
}

func TestMatchPartialFillRestsResidualWhenGtc(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 3), &trades)
	trades = trades[:0]

	o, out := matchOne(t, b, s, limitBuy(2, 200, 5000, 10), &trades)
	if out != MatchAcceptedRested || len(trades) != 1 || trades[0].Quantity != 3 ||
		o.Quantity != 7 || b.BestBid() != 5000 || b.ActiveOrderCount() != 1 {
		t.Fatalf("out=%d trades=%d q=%d bid=%d n=%d", out, len(trades), o.Quantity, b.BestBid(), b.ActiveOrderCount())
	}
}

func TestMatchSweepMultiLevelsInPriceTimeOrder(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 2), &trades)
	matchOne(t, b, s, limitSell(2, 100, 5100, 2), &trades)
	matchOne(t, b, s, limitSell(3, 100, 5200, 2), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, limitBuy(4, 200, 5200, 5), &trades)
	if out != MatchAcceptedFullyFilled || len(trades) != 3 {
		t.Fatalf("out=%d trades=%d", out, len(trades))
	}
	if trades[0].Price != 5000 || trades[1].Price != 5100 || trades[2].Price != 5200 || trades[2].Quantity != 1 {
		t.Fatalf("sweep order wrong: %+v", trades)
	}
	if b.BestAsk() != 5200 {
		t.Fatalf("bestAsk=%d want 5200", b.BestAsk())
	}
}

func TestMatchFifoTimePriorityWithinSameLevel(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 3), &trades)
	matchOne(t, b, s, limitSell(2, 200, 5000, 3), &trades)
	matchOne(t, b, s, limitSell(3, 300, 5000, 3), &trades)
	trades = trades[:0]

	matchOne(t, b, s, limitBuy(4, 999, 5000, 7), &trades)
	if len(trades) != 3 ||
		trades[0].MakerOrderID != 1 || trades[1].MakerOrderID != 2 || trades[2].MakerOrderID != 3 ||
		trades[0].Quantity != 3 || trades[1].Quantity != 3 || trades[2].Quantity != 1 {
		t.Fatalf("FIFO violated: %+v", trades)
	}
}

func TestMatchMarketBuyConsumesBestAsksToZeroLiquidity(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 3), &trades)
	matchOne(t, b, s, limitSell(2, 100, 5300, 2), &trades)
	trades = trades[:0]

	o, out := matchOne(t, b, s, NewOrder(3, 200, testSym, Buy, Market, 0, 10), &trades)
	if out != MatchAcceptedIocCanceled || len(trades) != 2 || o.Quantity != 5 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d q=%d n=%d", out, len(trades), o.Quantity, b.ActiveOrderCount())
	}
}

func TestMatchMarketBuyOnEmptyAsksReportsNoLiquidity(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	_, out := matchOne(t, b, s, NewOrder(1, 200, testSym, Buy, Market, 0, 5), &trades)
	if out != MatchRejectedMarketNoLiquidity || len(trades) != 0 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

func TestMatchMarketSellSweepsBidsHighToLow(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitBuy(1, 100, 4500, 2), &trades)
	matchOne(t, b, s, limitBuy(2, 100, 4700, 2), &trades)
	matchOne(t, b, s, limitBuy(3, 100, 4600, 2), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, NewOrder(4, 200, testSym, Sell, Market, 0, 5), &trades)
	if out != MatchAcceptedFullyFilled || len(trades) != 3 ||
		trades[0].Price != 4700 || trades[1].Price != 4600 || trades[2].Price != 4500 {
		t.Fatalf("out=%d trades=%+v", out, trades)
	}
}

func TestMatchRejectsInvalidLimitPrice(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	if _, out := matchOne(t, b, s, limitBuy(1, 100, 0, 10), &trades); out != MatchRejectedInvalid {
		t.Fatalf("price 0: out=%d", out)
	}
	if _, out := matchOne(t, b, s, limitBuy(2, 100, MaxPrice, 10), &trades); out != MatchRejectedInvalid {
		t.Fatalf("price MaxPrice: out=%d", out)
	}
}

func TestMatchRejectsZeroQuantity(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	if _, out := matchOne(t, b, s, limitBuy(1, 100, 5000, 0), &trades); out != MatchRejectedInvalid {
		t.Fatalf("out=%d", out)
	}
}

func TestMatchRejectsFokOnMarketOrder(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	o := NewOrderTif(1, 100, testSym, Buy, Market, 0, 5, FOK, 0)
	if _, out := matchOne(t, b, s, o, &trades); out != MatchRejectedInvalid {
		t.Fatalf("out=%d", out)
	}
}

// ─── TIF (IOC + FOK) ────────────────────────────────────────────────────

func TestTifIocFillableInFullActsLikeGtcButNoRest(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, tifOrd(1, 100, Sell, 5000, 10, GTC), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, tifOrd(2, 200, Buy, 5000, 10, IOC), &trades)
	if out != MatchAcceptedFullyFilled || len(trades) != 1 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

func TestTifIocPartiallyFillsAndDropsResidual(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, tifOrd(1, 100, Sell, 5000, 3, GTC), &trades)
	trades = trades[:0]

	o, out := matchOne(t, b, s, tifOrd(2, 200, Buy, 5000, 10, IOC), &trades)
	if out != MatchAcceptedIocCanceled || len(trades) != 1 || trades[0].Quantity != 3 ||
		o.Quantity != 7 || b.BestBid() != 0 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d q=%d bid=%d n=%d", out, len(trades), o.Quantity, b.BestBid(), b.ActiveOrderCount())
	}
}

func TestTifIocAgainstEmptyBookIsCanceled(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	_, out := matchOne(t, b, s, tifOrd(1, 200, Buy, 5000, 10, IOC), &trades)
	if out != MatchAcceptedIocCanceled || len(trades) != 0 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

func TestTifFokFillsAtomicallyOrRejects(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, tifOrd(1, 100, Sell, 5000, 3, GTC), &trades)
	matchOne(t, b, s, tifOrd(2, 100, Sell, 5100, 4, GTC), &trades)
	trades = trades[:0]

	// Total available at price ≤ 5100 = 7. FOK qty 7 should fill.
	_, outOk := matchOne(t, b, s, tifOrd(3, 200, Buy, 5100, 7, FOK), &trades)
	if outOk != MatchAcceptedFullyFilled || len(trades) != 2 {
		t.Fatalf("outOk=%d trades=%d", outOk, len(trades))
	}

	b.Reset()
	trades = trades[:0]
	matchOne(t, b, s, tifOrd(4, 100, Sell, 5000, 3, GTC), &trades)
	trades = trades[:0]

	// FOK qty 5 against available 3 — must reject atomically.
	_, outBad := matchOne(t, b, s, tifOrd(5, 200, Buy, 5000, 5, FOK), &trades)
	if outBad != MatchRejectedFokInsufficient || len(trades) != 0 ||
		b.ActiveOrderCount() != 1 || b.BestAsk() != 5000 {
		t.Fatalf("outBad=%d trades=%d n=%d ask=%d", outBad, len(trades), b.ActiveOrderCount(), b.BestAsk())
	}
}

func TestTifFokAgainstEmptyBookRejects(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	_, out := matchOne(t, b, s, tifOrd(1, 200, Buy, 5000, 1, FOK), &trades)
	if out != MatchRejectedFokInsufficient || len(trades) != 0 {
		t.Fatalf("out=%d trades=%d", out, len(trades))
	}
}

func TestTifFokRejectsWhenStpWouldFireBeforeFillingFully(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	// Account 999 sells 2; account 100 sells 5 (further down the FIFO).
	// FOK BUY from acct 100 wants 5 — would need to pass through the
	// acct-999 maker (2) then would STP-collide with its own maker (5).
	matchOne(t, b, s, tifOrd(1, 999, Sell, 5000, 2, GTC), &trades)
	matchOne(t, b, s, tifOrd(2, 100, Sell, 5000, 5, GTC), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, tifOrd(3, 100, Buy, 5000, 5, FOK), &trades)
	if out != MatchRejectedFokInsufficient || len(trades) != 0 || b.ActiveOrderCount() != 2 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

func TestTifFokMultiLevelSweepWhenFullyFillable(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, tifOrd(1, 100, Sell, 5000, 2, GTC), &trades)
	matchOne(t, b, s, tifOrd(2, 100, Sell, 5100, 2, GTC), &trades)
	matchOne(t, b, s, tifOrd(3, 100, Sell, 5200, 2, GTC), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, tifOrd(4, 200, Buy, 5200, 6, FOK), &trades)
	if out != MatchAcceptedFullyFilled || len(trades) != 3 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

// ─── STP (cancel-newest) ────────────────────────────────────────────────

func TestStpSameAccountSelfCrossCancelsAggressor(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 10), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, limitBuy(2, 100, 5000, 10), &trades)
	if out != MatchAbortedStp || len(trades) != 0 || b.ActiveOrderCount() != 1 || b.BestAsk() != 5000 {
		t.Fatalf("out=%d trades=%d n=%d ask=%d", out, len(trades), b.ActiveOrderCount(), b.BestAsk())
	}
}

func TestStpPriorFillsAgainstOthersStandBeforeStpAbort(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 999, 5000, 2), &trades)
	matchOne(t, b, s, limitSell(2, 999, 5000, 3), &trades)
	matchOne(t, b, s, limitSell(3, 100, 5000, 5), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, limitBuy(4, 100, 5000, 20), &trades)
	if out != MatchAbortedStp || len(trades) != 2 ||
		trades[0].MakerOrderID != 1 || trades[1].MakerOrderID != 2 ||
		trades[0].Quantity != 2 || trades[1].Quantity != 3 ||
		b.ActiveOrderCount() != 1 || b.BestAsk() != 5000 {
		t.Fatalf("out=%d trades=%+v n=%d ask=%d", out, trades, b.ActiveOrderCount(), b.BestAsk())
	}
}

func TestStpDoesNotFireOnDifferentAccounts(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 10), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, limitBuy(2, 200, 5000, 10), &trades)
	if out != MatchAcceptedFullyFilled || len(trades) != 1 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

func TestStpAbortsImmediatelyEvenAtFirstLevel(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 5), &trades)
	matchOne(t, b, s, limitSell(2, 200, 5100, 5), &trades)
	trades = trades[:0]

	// Account 100 buy at 5100 — hits own resting at 5000 first. STP fires,
	// NOTHING fills (no skipping past the collision).
	_, out := matchOne(t, b, s, limitBuy(3, 100, 5100, 10), &trades)
	if out != MatchAbortedStp || len(trades) != 0 || b.ActiveOrderCount() != 2 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

// ─── Market BUY MaxCost cap ─────────────────────────────────────────────

func TestMaxCostMarketBuyFillsExactlyUnderCap(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 5), &trades) // 5 @ 5000 = 25000
	matchOne(t, b, s, limitSell(2, 100, 5500, 5), &trades) // 5 @ 5500 = 27500
	trades = trades[:0]

	// After 5 @ 5000 (=25000), budget 5000 left → 5000/5500 = 0 affordable.
	o, out := matchOne(t, b, s, marketBuy(3, 200, 10, 30000), &trades)
	if out != MatchAcceptedIocCanceled || len(trades) != 1 ||
		trades[0].Price != 5000 || trades[0].Quantity != 5 || o.Quantity != 5 {
		t.Fatalf("out=%d trades=%+v q=%d", out, trades, o.Quantity)
	}
}

func TestMaxCostMarketBuyExceedingCapEarlyRejected(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 5), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, marketBuy(2, 200, 5, 4000), &trades)
	if out != MatchRejectedMaxCost || len(trades) != 0 || b.ActiveOrderCount() != 1 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

func TestMaxCostMarketBuyZeroCapMeansNoCap(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 3), &trades)
	matchOne(t, b, s, limitSell(2, 100, 5500, 3), &trades)
	matchOne(t, b, s, limitSell(3, 100, 6000, 3), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, marketBuy(4, 200, 9, 0), &trades)
	if out != MatchAcceptedFullyFilled || len(trades) != 3 || b.ActiveOrderCount() != 0 {
		t.Fatalf("out=%d trades=%d n=%d", out, len(trades), b.ActiveOrderCount())
	}
}

func TestMaxCostMarketBuyCapAlignsExactlyOnLevelBoundary(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 4), &trades)
	matchOne(t, b, s, limitSell(2, 100, 5500, 4), &trades)
	trades = trades[:0]

	// maxCost = 20000 → exactly 4 @ 5000 fills; none affordable at 5500.
	o, out := matchOne(t, b, s, marketBuy(3, 200, 10, 20000), &trades)
	if out != MatchAcceptedIocCanceled || len(trades) != 1 ||
		trades[0].Quantity != 4 || o.Quantity != 6 {
		t.Fatalf("out=%d trades=%+v q=%d", out, trades, o.Quantity)
	}
}

func TestMaxCostOnLimitOrderRejected(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	o := NewOrderTif(1, 100, testSym, Buy, Limit, 5000, 10, GTC, 50000)
	if _, out := matchOne(t, b, s, o, &trades); out != MatchRejectedInvalid {
		t.Fatalf("out=%d", out)
	}
}

func TestMaxCostOnMarketSellRejected(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	o := NewOrderTif(1, 100, testSym, Sell, Market, 0, 10, IOC, 50000)
	if _, out := matchOne(t, b, s, o, &trades); out != MatchRejectedInvalid {
		t.Fatalf("out=%d", out)
	}
}

func TestMaxCostCapsAveragePriceProperly(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 4900, 100), &trades)
	matchOne(t, b, s, limitSell(2, 100, 5050, 100), &trades)
	matchOne(t, b, s, limitSell(3, 100, 5200, 100), &trades)
	trades = trades[:0]

	const maxCost = int64(200000)
	matchOne(t, b, s, marketBuy(4, 200, 100, maxCost), &trades)

	var spent int64
	for _, tr := range trades {
		spent += int64(tr.Price) * int64(tr.Quantity)
	}
	if spent > maxCost {
		t.Fatalf("spent %d > cap %d", spent, maxCost)
	}
}

func TestMaxCostMarketBuyWithCapOnEmptyBookReportsNoLiquidity(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	_, out := matchOne(t, b, s, marketBuy(1, 200, 5, 1_000_000), &trades)
	if out != MatchRejectedMarketNoLiquidity || len(trades) != 0 {
		t.Fatalf("out=%d trades=%d", out, len(trades))
	}
}

func TestMaxCostMarketBuyBudgetBlockedWithLiquidityStillMaxCost(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 5), &trades)
	trades = trades[:0]

	_, out := matchOne(t, b, s, marketBuy(2, 200, 5, 4000), &trades)
	if out != MatchRejectedMaxCost || len(trades) != 0 {
		t.Fatalf("out=%d trades=%d", out, len(trades))
	}
}

// ─── Best bid/ask is exact after EVERY sweep exit (STP abort, budget stop) ─

func TestBboStpAbortAfterEmptyingBestAskLevelRederivesBestAsk(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 999, 5000, 2), &trades)
	matchOne(t, b, s, limitSell(2, 100, 5100, 5), &trades)
	trades = trades[:0]

	// Acct 100 lifts the 5000 level (emptying it), then collides with its
	// own ask at 5100: STP abort, prior fill stands.
	o, out := matchOne(t, b, s, limitBuy(3, 100, 5100, 10), &trades)
	if out != MatchAbortedStp || len(trades) != 1 || trades[0].Price != 5000 || trades[0].Quantity != 2 || o.Quantity != 0 {
		t.Fatalf("out=%d trades=%+v q=%d", out, trades, o.Quantity)
	}
	if b.BestAsk() != 5100 || b.ActiveOrderCount() != 1 {
		t.Fatalf("after STP abort: bestAsk=%d want 5100 (n=%d)", b.BestAsk(), b.ActiveOrderCount())
	}

	// Cancel the last ask: the side is empty and must say so.
	if got := b.CancelOrder(100, 2); got != CancelOK {
		t.Fatalf("cancel = %d, want OK", got)
	}
	if b.BestAsk() != -1 || b.ActiveOrderCount() != 0 {
		t.Fatalf("after cancelling last ask: bestAsk=%d want -1 (n=%d)", b.BestAsk(), b.ActiveOrderCount())
	}

	// A capped Market BUY against the now-empty side is NoLiquidity, not
	// MaxCost-blocked.
	trades = trades[:0]
	_, out = matchOne(t, b, s, marketBuy(4, 200, 5, 1_000_000), &trades)
	if out != MatchRejectedMarketNoLiquidity || len(trades) != 0 {
		t.Fatalf("capped market buy on empty asks: out=%d trades=%d, want NoLiquidity", out, len(trades))
	}
}

func TestBboStpAbortAfterEmptyingBestBidLevelRederivesBestBid(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitBuy(1, 999, 5100, 2), &trades)
	matchOne(t, b, s, limitBuy(2, 100, 5000, 5), &trades)
	trades = trades[:0]

	o, out := matchOne(t, b, s, limitSell(3, 100, 5000, 10), &trades)
	if out != MatchAbortedStp || len(trades) != 1 || trades[0].Price != 5100 || trades[0].Quantity != 2 || o.Quantity != 0 {
		t.Fatalf("out=%d trades=%+v q=%d", out, trades, o.Quantity)
	}
	if b.BestBid() != 5000 || b.ActiveOrderCount() != 1 {
		t.Fatalf("after STP abort: bestBid=%d want 5000 (n=%d)", b.BestBid(), b.ActiveOrderCount())
	}

	if got := b.CancelOrder(100, 2); got != CancelOK {
		t.Fatalf("cancel = %d, want OK", got)
	}
	if b.BestBid() != 0 || b.ActiveOrderCount() != 0 {
		t.Fatalf("after cancelling last bid: bestBid=%d want 0 (n=%d)", b.BestBid(), b.ActiveOrderCount())
	}

	trades = trades[:0]
	_, out = matchOne(t, b, s, NewOrder(4, 200, testSym, Sell, Market, 0, 5), &trades)
	if out != MatchRejectedMarketNoLiquidity || len(trades) != 0 {
		t.Fatalf("market sell on empty bids: out=%d trades=%d, want NoLiquidity", out, len(trades))
	}
}

func TestBboStpAbortWithoutPriorFillsLeavesBestUnchanged(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 5), &trades)
	matchOne(t, b, s, limitBuy(2, 100, 4900, 5), &trades)
	trades = trades[:0]

	if _, out := matchOne(t, b, s, limitBuy(3, 100, 5000, 5), &trades); out != MatchAbortedStp {
		t.Fatalf("buy: out=%d", out)
	}
	if _, out := matchOne(t, b, s, limitSell(4, 100, 4900, 5), &trades); out != MatchAbortedStp {
		t.Fatalf("sell: out=%d", out)
	}
	if len(trades) != 0 || b.BestAsk() != 5000 || b.BestBid() != 4900 || b.ActiveOrderCount() != 2 {
		t.Fatalf("trades=%d ask=%d bid=%d n=%d", len(trades), b.BestAsk(), b.BestBid(), b.ActiveOrderCount())
	}
}

func TestBboMaxCostStopAfterEmptyingBestAskLevelRederivesBestAsk(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 5), &trades) // 5 @ 5000 = 25000
	matchOne(t, b, s, limitSell(2, 100, 5500, 5), &trades)
	trades = trades[:0]

	// Budget 30000 buys all 5 @ 5000 (emptying that level); the 5000 left
	// cannot afford one unit at 5500, so the sweep stops there.
	o, out := matchOne(t, b, s, marketBuy(3, 200, 10, 30000), &trades)
	if out != MatchAcceptedIocCanceled || len(trades) != 1 || trades[0].Quantity != 5 || o.Quantity != 5 {
		t.Fatalf("out=%d trades=%+v q=%d", out, trades, o.Quantity)
	}
	if b.BestAsk() != 5500 || b.ActiveOrderCount() != 1 {
		t.Fatalf("after maxCost stop: bestAsk=%d want 5500 (n=%d)", b.BestAsk(), b.ActiveOrderCount())
	}

	if got := b.CancelOrder(100, 2); got != CancelOK {
		t.Fatalf("cancel = %d, want OK", got)
	}
	if b.BestAsk() != -1 || b.ActiveOrderCount() != 0 {
		t.Fatalf("after cancelling last ask: bestAsk=%d want -1 (n=%d)", b.BestAsk(), b.ActiveOrderCount())
	}

	trades = trades[:0]
	_, out = matchOne(t, b, s, marketBuy(4, 200, 5, 1_000_000), &trades)
	if out != MatchRejectedMarketNoLiquidity || len(trades) != 0 {
		t.Fatalf("capped market buy on empty asks: out=%d trades=%d, want NoLiquidity", out, len(trades))
	}
}

func TestBboMaxCostStopMidLevelKeepsBestAsk(t *testing.T) {
	b, s := NewOrderBook(), NewStandardMatchingStrategy()
	var trades []Trade
	matchOne(t, b, s, limitSell(1, 100, 5000, 5), &trades)
	matchOne(t, b, s, limitSell(2, 100, 5500, 5), &trades)
	trades = trades[:0]

	// Budget 12000 affords 2 @ 5000; the level keeps 3 and stays the best.
	o, out := matchOne(t, b, s, marketBuy(3, 200, 10, 12000), &trades)
	if out != MatchAcceptedIocCanceled || len(trades) != 1 || trades[0].Quantity != 2 || o.Quantity != 8 {
		t.Fatalf("out=%d trades=%+v q=%d", out, trades, o.Quantity)
	}
	if b.BestAsk() != 5000 || b.LevelQuantity(Sell, 5000) != 3 || b.ActiveOrderCount() != 2 {
		t.Fatalf("bestAsk=%d qty@5000=%d n=%d", b.BestAsk(), b.LevelQuantity(Sell, 5000), b.ActiveOrderCount())
	}
}

// ─── Property tests: random flow preserves FIFO, STP, and no-cross ──────

func TestPropertyRandomFlowPreservesFifoAndStpAndCross(t *testing.T) {
	seeds := []int64{0xC0FFEE, 0xDEADBEEF, 0xCAFEBABE}
	for _, seed := range seeds {
		seed := seed
		t.Run("", func(t *testing.T) {
			runPropertyFlow(t, seed)
		})
	}
}

func runPropertyFlow(t *testing.T, seed int64) {
	const (
		nAccounts = 8
		nIters    = 10_000
		pLo       = 4000
		pHi       = 6000
	)
	rng := rand.New(rand.NewSource(seed))

	b, s := NewOrderBook(), NewStandardMatchingStrategy()

	// Per-price maker arrival order (FIFO reference model).
	perPriceBids := map[Price][]OrderID{}
	perPriceAsks := map[Price][]OrderID{}
	type resterMeta struct {
		acct  AccountID
		side  OrderSide
		price Price
	}
	rester := map[OrderID]resterMeta{}
	var resterIDs []OrderID // insertion-ordered ids for random pick

	nextID := OrderID(1)
	nRest, nCancel, nIoc, nCross, nStp := 0, 0, 0, 0, 0

	removeRester := func(id OrderID) {
		delete(rester, id)
		for i, v := range resterIDs {
			if v == id {
				resterIDs = append(resterIDs[:i], resterIDs[i+1:]...)
				break
			}
		}
	}

	for i := 0; i < nIters; i++ {
		var trades []Trade
		r := rng.Intn(100)

		if r < 70 || len(rester) == 0 {
			acct := AccountID(rng.Intn(nAccounts) + 1)
			side := Buy
			if rng.Intn(2) == 1 {
				side = Sell
			}
			o := NewOrder(nextID, acct, testSym, side, Limit,
				Price(rng.Intn(pHi-pLo+1)+pLo), Quantity(rng.Intn(5)+1))
			nextID++
			out := s.Match(b, &o, &trades)
			switch out {
			case MatchAbortedStp:
				nStp++
			case MatchAcceptedRested:
				rester[o.ID] = resterMeta{acct: o.AccountID, side: o.Side, price: o.Price}
				resterIDs = append(resterIDs, o.ID)
				if o.Side == Buy {
					perPriceBids[o.Price] = append(perPriceBids[o.Price], o.ID)
				} else {
					perPriceAsks[o.Price] = append(perPriceAsks[o.Price], o.ID)
				}
				nRest++
			case MatchAcceptedFullyFilled:
				nCross++
			}
		} else if r < 85 {
			id := resterIDs[rng.Intn(len(resterIDs))]
			meta := rester[id]
			if b.CancelOrder(meta.acct, id) == CancelOK {
				q := perPriceBids
				if meta.side == Sell {
					q = perPriceAsks
				}
				v := q[meta.price]
				for j, x := range v {
					if x == id {
						q[meta.price] = append(v[:j], v[j+1:]...)
						break
					}
				}
				removeRester(id)
				nCancel++
			}
		} else {
			acct := AccountID(rng.Intn(nAccounts) + 1)
			side := Buy
			if rng.Intn(2) == 1 {
				side = Sell
			}
			ioc := NewOrderTif(nextID, acct, testSym, side, Limit,
				Price(rng.Intn(pHi-pLo+1)+pLo), Quantity(rng.Intn(5)+1), IOC, 0)
			nextID++
			s.Match(b, &ioc, &trades)
			nIoc++
		}

		for _, tr := range trades {
			// (P3) STP: no self-trade ever.
			if tr.MakerAccount == tr.TakerAccount {
				t.Fatalf("iter %d: self-trade acct=%d", i, tr.MakerAccount)
			}
			// (P1) FIFO: matched maker must be the arrival-queue head.
			q := perPriceBids
			if tr.MakerSide == Sell {
				q = perPriceAsks
			}
			v := q[tr.Price]
			if len(v) == 0 {
				t.Fatalf("iter %d: trade at %d but arrival queue empty", i, tr.Price)
			}
			if v[0] != tr.MakerOrderID {
				t.Fatalf("iter %d: FIFO head %d != maker %d at price %d", i, v[0], tr.MakerOrderID, tr.Price)
			}
			// Pop the maker if it fully filled (left the book).
			stillActive := false
			b.ForEachActiveOrder(func(o *Order, _ OrderSide) {
				if o.ID == tr.MakerOrderID {
					stillActive = true
				}
			})
			if !stillActive {
				q[tr.Price] = v[1:]
				if _, ok := rester[tr.MakerOrderID]; ok {
					removeRester(tr.MakerOrderID)
				}
			}
		}

		// (P4) bestBid < bestAsk whenever both sides populated.
		if b.BestBid() > 0 && b.BestAsk() != -1 && b.BestBid() >= b.BestAsk() {
			t.Fatalf("iter %d: crossed book bid=%d ask=%d", i, b.BestBid(), b.BestAsk())
		}
	}

	if nRest == 0 || nCancel == 0 || nIoc == 0 || nCross == 0 {
		t.Fatalf("insufficient coverage: rest=%d cancel=%d ioc=%d cross=%d stp=%d",
			nRest, nCancel, nIoc, nCross, nStp)
	}
}
