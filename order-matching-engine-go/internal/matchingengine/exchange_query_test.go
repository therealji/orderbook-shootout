package matchingengine

// Tests for reading a live book: Exchange.QueryBook / Submitter.QueryBook run
// the reader on the owning shard worker; GetOrderBook is only for a stopped
// exchange. The concurrent tests are meant to be run with -race.

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueryBookSeesCallersUnflushedCommands(t *testing.T) {
	engine := NewExchange(2)
	defer engine.Stop()
	sym := engine.RegisterSymbol("Q", -1)
	sm := engine.NewSubmitter()

	// Neither order is flushed by the caller; QueryBook must push them first.
	sm.Submit(NewOrder(1, 1, sym, Buy, Limit, 5000, 10), -1)
	sm.Submit(NewOrder(2, 2, sym, Sell, Limit, 5100, 7), -1)
	var n int
	var bid, ask Price
	if !sm.QueryBook(sym, func(b *OrderBook) {
		n, bid, ask = b.ActiveOrderCount(), b.BestBid(), b.BestAsk()
	}) {
		t.Fatal("QueryBook returned false on a running exchange")
	}
	if n != 2 || bid != 5000 || ask != 5100 {
		t.Fatalf("snapshot n=%d bid=%d ask=%d, want 2/5000/5100", n, bid, ask)
	}

	// A cancel issued just before the query is visible to it too.
	sm.Cancel(sym, 1, 1)
	if !sm.QueryBook(sym, func(b *OrderBook) { n, bid = b.ActiveOrderCount(), b.BestBid() }) {
		t.Fatal("QueryBook returned false")
	}
	if n != 1 || bid != 0 {
		t.Fatalf("after cancel: n=%d bid=%d, want 1/0", n, bid)
	}
}

func TestQueryBookUnknownSymbolReturnsFalse(t *testing.T) {
	engine := NewExchange(1)
	defer engine.Stop()
	sm := engine.NewSubmitter()
	called := false
	fn := func(*OrderBook) { called = true }
	if engine.QueryBook(42, fn) || sm.QueryBook(42, fn) || engine.QueryBook(-1, fn) {
		t.Fatal("QueryBook on an unknown symbol returned true")
	}
	if called {
		t.Fatal("fn ran for an unknown symbol")
	}
}

func TestQueryBookAfterStopReturnsFalseWithoutHanging(t *testing.T) {
	engine := NewExchange(1)
	sym := engine.RegisterSymbol("Q", -1)
	sm := engine.NewSubmitter()
	sm.Submit(NewOrder(1, 1, sym, Buy, Limit, 5000, 10), -1)
	sm.Flush()
	engine.Stop()

	done := make(chan [2]bool, 1)
	go func() {
		noop := func(*OrderBook) {}
		sm.Submit(NewOrder(2, 1, sym, Buy, Limit, 5001, 10), -1) // un-flushed batch
		done <- [2]bool{engine.QueryBook(sym, noop), sm.QueryBook(sym, noop)}
	}()
	select {
	case got := <-done:
		if got[0] || got[1] {
			t.Fatalf("QueryBook on a stopped exchange returned %v, want false", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("QueryBook hung on a stopped exchange")
	}
	// RegisterSymbol must not hang either, and Stop is idempotent.
	engine.RegisterSymbol("LATE", -1)
	engine.Stop()
}

// Queries in flight when the exchange stops are either served or refused;
// none may be left waiting on a worker that has exited.
func TestQueryBookRacingStopNeverHangs(t *testing.T) {
	for round := 0; round < 20; round++ {
		engine := NewExchange(2)
		sym := engine.RegisterSymbol("Q", -1)
		var served, refused atomic.Int64
		var nextID atomic.Uint64
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(viaSubmitter bool) {
				defer wg.Done()
				sm := engine.NewSubmitter()
				for {
					ran := false
					var ok bool
					if viaSubmitter {
						sm.Submit(NewOrder(OrderID(nextID.Add(1)), 1, sym, Buy, Limit, 5000, 1), -1)
						ok = sm.QueryBook(sym, func(*OrderBook) { ran = true })
					} else {
						ok = engine.QueryBook(sym, func(*OrderBook) { ran = true })
					}
					if ok != ran {
						t.Errorf("QueryBook returned %v but fn ran=%v", ok, ran)
						return
					}
					if !ok {
						refused.Add(1)
						return
					}
					served.Add(1)
				}
			}(g%2 == 0)
		}
		for served.Load() < 50 {
			time.Sleep(50 * time.Microsecond)
		}
		engine.Stop()
		finished := make(chan struct{})
		go func() { wg.Wait(); close(finished) }()
		select {
		case <-finished:
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d: a QueryBook caller is still blocked 10s after Stop()", round)
		}
		if refused.Load() != 4 {
			t.Fatalf("round %d: %d callers saw the stop, want 4", round, refused.Load())
		}
	}
}

func TestGetOrderBookIsNilUntilStopped(t *testing.T) {
	engine := NewExchange(1)
	sym := engine.RegisterSymbol("G", -1)
	sm := engine.NewSubmitter()
	sm.Submit(NewOrder(1, 1, sym, Buy, Limit, 5000, 10), -1)
	if !sm.QueryBook(sym, func(*OrderBook) {}) { // book exists and has processed the order
		t.Fatal("QueryBook failed")
	}
	if engine.GetOrderBook(sym) != nil {
		t.Fatal("GetOrderBook returned a live book while the exchange is running")
	}
	engine.Stop()
	book := engine.GetOrderBook(sym)
	if book == nil || book.ActiveOrderCount() != 1 || book.BestBid() != 5000 {
		t.Fatalf("GetOrderBook after Stop: %v", book)
	}
}

// snapshotProblem checks, from inside a QueryBook func, that one ask level is
// internally consistent. It returns "" when it is.
func snapshotProblem(b *OrderBook, price Price, maxDepth int) (problem string, depth int) {
	level := b.Level(price, Sell)
	n, sum := 0, Quantity(0)
	prev := int32(-1)
	for slot := level.HeadSlot; slot >= 0; {
		if int(slot) >= len(level.Orders) {
			return fmt.Sprintf("slot %d beyond pool len %d", slot, len(level.Orders)), n
		}
		o := &level.Orders[slot]
		if !o.Active || o.Quantity == 0 || o.Price != price || o.Prev != prev {
			return fmt.Sprintf("bad node at slot %d: %+v (want prev %d)", slot, *o, prev), n
		}
		sum += o.Quantity
		n++
		if n > maxDepth {
			return fmt.Sprintf("walked %d nodes, more than were ever resting (%d)", n, maxDepth), n
		}
		prev, slot = slot, o.Next
	}
	if n != int(level.ActiveCount) || prev != level.TailSlot {
		return fmt.Sprintf("walked %d nodes ending at slot %d, level says active=%d tail=%d", n, prev, level.ActiveCount, level.TailSlot), n
	}
	if sum != b.LevelQuantity(Sell, price) {
		return fmt.Sprintf("walk sum %d != LevelQuantity %d", sum, b.LevelQuantity(Sell, price)), n
	}
	if b.AskMask().Test(uint64(price)) != (n > 0) {
		return fmt.Sprintf("ask mask bit=%v with %d resting", b.AskMask().Test(uint64(price)), n), n
	}
	wantBest := Price(-1)
	if n > 0 {
		wantBest = price
	}
	if b.BestAsk() != wantBest {
		return fmt.Sprintf("bestAsk=%d with %d resting at %d", b.BestAsk(), n, price), n
	}
	if b.ActiveOrderCount() != n {
		return fmt.Sprintf("ActiveOrderCount=%d, level holds %d", b.ActiveOrderCount(), n), n
	}
	return "", n
}

// Readers query a book while a producer repeatedly builds a deep ask level
// and sweeps it empty. Every snapshot must be internally consistent and
// nothing may race or panic.
func TestQueryBookConcurrentWithAddsAndSweeps(t *testing.T) {
	const (
		depth        = 100
		minCycles    = 20
		wantSnaps    = 1000 // keep producing until the readers have this many...
		wantPartial  = 50   // ...of which this many caught the level half-built
		readers      = 3
		price        = Price(200)
		produceLimit = 20 * time.Second
	)
	engine := NewExchange(2)
	defer engine.Stop()
	sym := engine.RegisterSymbol("DEEP", -1)

	var stop atomic.Bool
	var snapshots, partial atomic.Int64
	var firstProblem atomic.Value
	var wg sync.WaitGroup
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(viaSubmitter bool) {
			defer wg.Done()
			sm := engine.NewSubmitter()
			for !stop.Load() {
				var problem string
				var n int
				fn := func(b *OrderBook) { problem, n = snapshotProblem(b, price, depth) }
				var ok bool
				if viaSubmitter {
					ok = sm.QueryBook(sym, fn)
				} else {
					ok = engine.QueryBook(sym, fn)
				}
				if !ok {
					firstProblem.CompareAndSwap(nil, "QueryBook returned false on a running exchange")
					return
				}
				if problem != "" {
					firstProblem.CompareAndSwap(nil, problem)
					return
				}
				snapshots.Add(1)
				if n > 0 && n < depth {
					partial.Add(1)
				}
			}
		}(r%2 == 0)
	}

	sm := engine.NewSubmitter()
	var id OrderID = 1
	began := time.Now()
	for c := 0; ; c++ {
		enough := snapshots.Load() >= wantSnaps && partial.Load() >= wantPartial
		if c >= minCycles && (enough || firstProblem.Load() != nil || time.Since(began) > produceLimit) {
			break
		}
		for k := 0; k < depth; k++ {
			sm.Submit(NewOrder(id, 1, sym, Sell, Limit, price, 1), -1)
			id++
			if k%10 == 9 {
				sm.Flush()
			}
		}
		sm.Submit(NewOrder(id, 2, sym, Buy, Limit, price, depth), -1) // sweeps the level empty
		id++
		// The producer's own view right after its sweep (still un-flushed
		// here): the level is empty. Waiting for it also keeps the ring
		// short, so the readers' queries are served promptly.
		var problem string
		var n int
		if !sm.QueryBook(sym, func(b *OrderBook) { problem, n = snapshotProblem(b, price, depth) }) {
			t.Fatal("producer QueryBook returned false")
		}
		if problem != "" || n != 0 {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("cycle %d: producer's snapshot after its sweep: problem=%q depth=%d, want empty level", c, problem, n)
		}
	}
	stop.Store(true)
	wg.Wait()

	if p := firstProblem.Load(); p != nil {
		t.Fatalf("inconsistent snapshot: %v", p)
	}
	if snapshots.Load() < wantSnaps || partial.Load() < wantPartial {
		t.Fatalf("too little overlap to mean anything: %d snapshots, %d of a partially built level", snapshots.Load(), partial.Load())
	}
	t.Logf("%d consistent snapshots, %d of them of a partially built level", snapshots.Load(), partial.Load())
}

// A new registration whose shard ring is full must wait for the worker without
// holding the symbol-table lock: the worker may be inside a trade callback
// that calls GetSymbolName, and it is the only one who can make room.
func TestRegisterSymbolWithFullRingDoesNotBlockSymbolLookups(t *testing.T) {
	engine := NewExchange(1)
	symA := engine.RegisterSymbol("A", 0)

	gate := make(chan struct{})    // closed to let the worker out of the callback
	entered := make(chan struct{}) // closed when the worker is first inside it
	var once sync.Once
	var lookups atomic.Int64
	engine.SetTradeCallback(func(trades []Trade) {
		once.Do(func() { close(entered) })
		<-gate
		for _, tr := range trades {
			if engine.GetSymbolName(tr.SymbolID) == "A" {
				lookups.Add(1)
			}
		}
	})

	// One trade parks the worker inside the callback.
	sm := engine.NewSubmitter()
	sm.Submit(NewOrder(1, 1, symA, Sell, Limit, 100, 1), -1)
	sm.Submit(NewOrder(2, 2, symA, Buy, Limit, 100, 1), -1)
	sm.Flush()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("worker never reached the trade callback")
	}

	// Fill the ring to the brim with more crossing pairs.
	queue := engine.shards[0].queue
	id := OrderID(3)
	for {
		side, acct := Sell, AccountID(1)
		if id%2 == 0 {
			side, acct = Buy, AccountID(2)
		}
		if !queue.Push(Command{Type: CmdAdd, Order: NewOrder(id, acct, symA, side, Limit, 100, 1)}) {
			break
		}
		id++
	}

	// A new symbol on the same shard: its CmdRegister cannot be enqueued yet.
	registered := make(chan int32, 1)
	go func() { registered <- engine.RegisterSymbol("NEW", 0) }()
	select {
	case got := <-registered:
		t.Fatalf("RegisterSymbol returned %d while the ring was full and the worker parked", got)
	case <-time.After(100 * time.Millisecond):
	}

	// While it waits, the table must stay readable: lookups, the fast path
	// for an existing name, and the not-yet-published new name.
	looked := make(chan string, 1)
	go func() {
		name := engine.GetSymbolName(symA)
		if engine.RegisterSymbol("A", 0) != symA {
			name = "fast path returned a different id"
		}
		if _, ok := engine.ShardIDForSymbol(symA + 1); ok {
			name = "new id visible before its Register was enqueued"
		}
		looked <- name
	}()
	select {
	case name := <-looked:
		if name != "A" {
			t.Fatalf("lookup during a pending registration: %q", name)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("symbol table is locked while RegisterSymbol waits on a full ring")
	}

	// Let the worker go: its callback's GetSymbolName must not deadlock, the
	// ring drains, and the registration completes.
	close(gate)
	var newID int32
	select {
	case newID = <-registered:
	case <-time.After(20 * time.Second):
		t.Fatal("deadlock: RegisterSymbol never completed after the worker was released")
	}
	if newID != symA+1 {
		t.Fatalf("new symbol id = %d, want %d", newID, symA+1)
	}
	if !engine.QueryBook(newID, func(*OrderBook) {}) {
		t.Fatal("new symbol has no book after RegisterSymbol returned")
	}
	engine.Stop()
	if lookups.Load() == 0 {
		t.Fatal("trade callback never looked a symbol up")
	}
}

// Many goroutines race to register the same new symbol and immediately
// submit to it. The Register is enqueued before the id is published, so no
// order can reach the shard ahead of it and be dropped.
func TestRegisterSymbolIsEnqueuedBeforeIdIsVisible(t *testing.T) {
	const symbols, producers = 4, 8
	engine := NewExchange(2)
	ids := make([]int32, symbols)
	var nextID atomic.Uint64
	for si := 0; si < symbols; si++ {
		name := fmt.Sprintf("R%d", si)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for p := 0; p < producers; p++ {
			wg.Add(1)
			go func(first bool) {
				defer wg.Done()
				sm := engine.NewSubmitter()
				<-start
				sym := engine.RegisterSymbol(name, -1)
				if first {
					ids[si] = sym
				}
				oid := nextID.Add(1)
				sm.Submit(NewOrder(OrderID(oid), AccountID(oid), sym, Buy, Limit, 100, 1), -1)
				sm.Flush()
			}(p == 0)
		}
		close(start)
		wg.Wait()
	}
	engine.Stop()
	for si := 0; si < symbols; si++ {
		book := engine.GetOrderBook(ids[si])
		if book == nil || book.ActiveOrderCount() != producers {
			n := -1
			if book != nil {
				n = book.ActiveOrderCount()
			}
			t.Fatalf("symbol %d: %d/%d orders reached the book", si, n, producers)
		}
	}
}
