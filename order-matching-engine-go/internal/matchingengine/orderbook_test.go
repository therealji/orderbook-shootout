package matchingengine

import (
	"sync"
	"testing"
	"time"
)

type tradeSink struct {
	mu     sync.Mutex
	cond   *sync.Cond
	trades []Trade
}

func newTradeSink() *tradeSink {
	s := &tradeSink{}
	s.cond = sync.NewCond(&s.mu)
	return s
}

func (s *tradeSink) waitFor(count int, timeout time.Duration) []Trade {
	deadline := time.Now().Add(timeout)
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.trades) < count {
		now := time.Now()
		if !now.Before(deadline) {
			break
		}
		// Use a goroutine for timeout because sync.Cond has no Wait with timeout.
		timer := time.AfterFunc(deadline.Sub(now), func() {
			s.mu.Lock()
			s.cond.Broadcast()
			s.mu.Unlock()
		})
		s.cond.Wait()
		timer.Stop()
		if !time.Now().Before(deadline) && len(s.trades) < count {
			break
		}
	}
	out := make([]Trade, len(s.trades))
	copy(out, s.trades)
	return out
}

func (s *tradeSink) clear() {
	s.mu.Lock()
	s.trades = s.trades[:0]
	s.mu.Unlock()
}

func makeEngineWithSink(t *testing.T, numWorkers int) (*Exchange, *tradeSink, *Submitter) {
	t.Helper()
	engine := NewExchange(numWorkers)
	sink := newTradeSink()
	engine.SetTradeCallback(func(trades []Trade) {
		sink.mu.Lock()
		sink.trades = append(sink.trades, trades...)
		sink.cond.Broadcast()
		sink.mu.Unlock()
	})
	return engine, sink, engine.NewSubmitter()
}

func countActiveOrdersAt(book *OrderBook, price Price, side OrderSide) int {
	level := book.Level(price, side)
	count := 0
	for _, o := range level.Orders {
		if o.Active {
			count++
		}
	}
	return count
}

func getFirstActive(book *OrderBook, price Price, side OrderSide) *Order {
	level := book.Level(price, side)
	for i := range level.Orders {
		if level.Orders[i].Active {
			return &level.Orders[i]
		}
	}
	return nil
}

func waitForTrades(submitter *Submitter, sink *tradeSink, count int) []Trade {
	submitter.Flush()
	return sink.waitFor(count, 200*time.Millisecond)
}

func waitForProcessing(submitter *Submitter) {
	submitter.Flush()
	time.Sleep(50 * time.Millisecond)
}

func TestAddOrder(t *testing.T) {
	engine, _, submitter := makeEngineWithSink(t, 0)
	symID := engine.RegisterSymbol("TEST", -1)
	submitter.Submit(NewOrder(1, 1, symID, Sell, Limit, 10000, 10), -1)

	submitter.Flush()
	engine.Stop()

	book := engine.GetOrderBook(symID)
	if book == nil {
		t.Fatal("book is nil")
	}
	if got := countActiveOrdersAt(book, 10000, Sell); got != 1 {
		t.Fatalf("want 1 active sell at 10000, got %d", got)
	}
	node := getFirstActive(book, 10000, Sell)
	if node == nil {
		t.Fatal("no active order")
	}
	if node.Quantity != 10 {
		t.Fatalf("want qty 10, got %d", node.Quantity)
	}
}

func TestMatchFull(t *testing.T) {
	engine, sink, submitter := makeEngineWithSink(t, 0)
	symID := engine.RegisterSymbol("TEST", -1)
	submitter.Submit(NewOrder(1, 1, symID, Sell, Limit, 10000, 10), -1)
	submitter.Submit(NewOrder(2, 2, symID, Buy, Limit, 10000, 10), -1)

	trades := waitForTrades(submitter, sink, 1)
	if len(trades) != 1 {
		t.Fatalf("want 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 10 {
		t.Fatalf("want qty 10, got %d", trades[0].Quantity)
	}

	engine.Stop()
	book := engine.GetOrderBook(symID)
	if got := countActiveOrdersAt(book, 10000, Sell); got != 0 {
		t.Fatalf("want 0 active sell, got %d", got)
	}
	if got := countActiveOrdersAt(book, 10000, Buy); got != 0 {
		t.Fatalf("want 0 active buy, got %d", got)
	}
}

func TestMatchPartial(t *testing.T) {
	engine, sink, submitter := makeEngineWithSink(t, 0)
	symID := engine.RegisterSymbol("TEST", -1)
	submitter.Submit(NewOrder(1, 1, symID, Sell, Limit, 10000, 20), -1)
	submitter.Submit(NewOrder(2, 2, symID, Buy, Limit, 10000, 10), -1)

	trades := waitForTrades(submitter, sink, 1)
	if len(trades) != 1 {
		t.Fatalf("want 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 10 {
		t.Fatalf("want qty 10, got %d", trades[0].Quantity)
	}

	engine.Stop()
	book := engine.GetOrderBook(symID)
	if got := countActiveOrdersAt(book, 10000, Sell); got != 1 {
		t.Fatalf("want 1 active sell, got %d", got)
	}
	node := getFirstActive(book, 10000, Sell)
	if node == nil {
		t.Fatal("no active sell")
	}
	if node.Quantity != 10 {
		t.Fatalf("want qty 10, got %d", node.Quantity)
	}
	if node.ID != 1 {
		t.Fatalf("want id 1, got %d", node.ID)
	}
}

func TestNoMatch(t *testing.T) {
	engine, sink, submitter := makeEngineWithSink(t, 0)
	symID := engine.RegisterSymbol("TEST", -1)
	submitter.Submit(NewOrder(1, 1, symID, Sell, Limit, 10100, 10), -1)
	submitter.Submit(NewOrder(2, 2, symID, Buy, Limit, 10000, 10), -1)

	submitter.Flush()
	trades := sink.waitFor(1, 50*time.Millisecond)
	if len(trades) != 0 {
		t.Fatalf("want 0 trades, got %d", len(trades))
	}

	engine.Stop()
	book := engine.GetOrderBook(symID)
	if got := countActiveOrdersAt(book, 10100, Sell); got != 1 {
		t.Fatalf("want 1 active sell at 10100, got %d", got)
	}
	if got := countActiveOrdersAt(book, 10000, Buy); got != 1 {
		t.Fatalf("want 1 active buy at 10000, got %d", got)
	}
}

func TestCancelOrder(t *testing.T) {
	engine, _, submitter := makeEngineWithSink(t, 0)
	symID := engine.RegisterSymbol("TEST", -1)
	submitter.Submit(NewOrder(1, 1, symID, Sell, Limit, 10000, 10), -1)

	waitForProcessing(submitter)

	submitter.Cancel(symID, 1, 1)
	submitter.Flush()

	engine.Stop()
	book := engine.GetOrderBook(symID)
	if got := countActiveOrdersAt(book, 10000, Sell); got != 0 {
		t.Fatalf("want 0 active sell, got %d", got)
	}
}

func TestMarketOrderFullFill(t *testing.T) {
	engine, sink, submitter := makeEngineWithSink(t, 0)
	symID := engine.RegisterSymbol("TEST", -1)
	submitter.Submit(NewOrder(1, 1, symID, Sell, Limit, 10000, 10), -1)

	waitForProcessing(submitter)
	sink.clear()

	submitter.Submit(NewOrder(2, 2, symID, Buy, Market, 0, 10), -1)

	trades := waitForTrades(submitter, sink, 1)
	if len(trades) != 1 {
		t.Fatalf("want 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 10 {
		t.Fatalf("want qty 10, got %d", trades[0].Quantity)
	}
	if trades[0].Price != 10000 {
		t.Fatalf("want price 10000, got %d", trades[0].Price)
	}

	engine.Stop()
}

func TestMultiAssetIsolation(t *testing.T) {
	engine, sink, submitter := makeEngineWithSink(t, 0)
	aapl := engine.RegisterSymbol("AAPL", -1)
	goog := engine.RegisterSymbol("GOOG", -1)

	submitter.Submit(NewOrder(1, 1, aapl, Sell, Limit, 15000, 100), -1)
	submitter.Submit(NewOrder(2, 2, goog, Buy, Limit, 15000, 100), -1)
	submitter.Submit(NewOrder(3, 2, aapl, Buy, Limit, 15000, 50), -1)

	trades := waitForTrades(submitter, sink, 1)
	if len(trades) != 1 {
		t.Fatalf("want 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 50 {
		t.Fatalf("want qty 50, got %d", trades[0].Quantity)
	}
	if trades[0].MakerOrderID != 1 {
		t.Fatalf("want maker 1, got %d", trades[0].MakerOrderID)
	}
	if trades[0].TakerOrderID != 3 {
		t.Fatalf("want taker 3, got %d", trades[0].TakerOrderID)
	}
	if trades[0].SymbolID != aapl {
		t.Fatalf("want symbol %d, got %d", aapl, trades[0].SymbolID)
	}

	engine.Stop()
}

func TestSmartSharding(t *testing.T) {
	engine := NewExchange(2)
	submitter := engine.NewSubmitter()

	symA := engine.RegisterSymbol("SYM_A", 0)
	symB := engine.RegisterSymbol("SYM_B", 1)

	submitter.Submit(NewOrder(1, 1, symA, Buy, Limit, 100, 10), -1)
	submitter.Submit(NewOrder(2, 2, symB, Buy, Limit, 100, 10), -1)
	submitter.Flush()

	engine.Stop()

	bookA := engine.GetOrderBook(symA)
	bookB := engine.GetOrderBook(symB)

	if bookA == nil {
		t.Fatal("book A is nil")
	}
	if bookB == nil {
		t.Fatal("book B is nil")
	}
}
