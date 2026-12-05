package matchingengine

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const (
	ProducerBatchSize  = 256
	RingBufferCapacity = 65_536
)

type CommandType uint8

const (
	CmdAdd CommandType = iota
	CmdCancel
	CmdRegister
	CmdStop
	CmdReset
	// CmdQuery runs a caller-supplied read-only func against one book on the
	// shard's worker goroutine (see Exchange.QueryBook).
	CmdQuery
)

type Command struct {
	Type      CommandType
	Order     Order     // for Add
	OrderID   OrderID   // for Cancel; for Query: the pending-query id
	AccountID AccountID // for Cancel (ownership check at the book)
	SymbolID  int32     // for Cancel, Register, Query
}

type TradeCallback func(trades []Trade)

type Shard struct {
	queue            *RingBuffer[Command]
	books            []*OrderBook // touched only by this shard's worker until it has exited
	matchingStrategy *StandardMatchingStrategy
	tradeBuffer      []Trade
	onTrade          *atomic.Pointer[TradeCallback]
}

// bookQuery is one pending QueryBook call. The func and reply channel live
// here, keyed by id, rather than in Command, so the ring element stays the
// same size.
type bookQuery struct {
	fn   func(book *OrderBook)
	done chan bool // buffered(1): true once fn has run, false if there is no such book
}

type Exchange struct {
	shards          []*Shard
	workerDone      []chan struct{} // per worker; closed when that worker goroutine has exited
	wg              sync.WaitGroup
	onTrade         *atomic.Pointer[TradeCallback]
	registerMu      sync.Mutex   // serialises NEW symbol registrations; taken before symbolMu, never the reverse
	symbolMu        sync.RWMutex // guards the three symbol tables; never held across a ring push or a wait
	symbolNameToID  map[string]int32
	symbolIDToName  []string
	symbolIDToShard []int
	stopped         atomic.Bool // Stop() has been called
	workersExited   atomic.Bool // every worker goroutine has returned

	queryMu        sync.Mutex // guards the two fields below; never held across a ring push, fn, or a wait
	pendingQueries map[uint64]*bookQuery
	nextQueryID    uint64
}

// Submitter holds the per-goroutine command batches. Each producer goroutine
// (benchmark worker, TCP client handler, etc.) creates its own Submitter to
// mirror the C++ thread_local CommandBatch pattern.
type Submitter struct {
	exchange *Exchange
	batches  [][]Command
}

func (e *Exchange) NewSubmitter() *Submitter {
	return &Submitter{
		exchange: e,
		batches:  make([][]Command, len(e.shards)),
	}
}

func (s *Submitter) ensureBatch(shardID int) {
	if s.batches[shardID] == nil {
		s.batches[shardID] = make([]Command, 0, ProducerBatchSize)
	}
}

func (s *Submitter) Submit(order Order, shardHint int32) {
	shardID, ok := s.shardFor(order.SymbolID, shardHint)
	if !ok {
		return
	}
	s.ensureBatch(shardID)
	s.batches[shardID] = append(s.batches[shardID], Command{
		Type:  CmdAdd,
		Order: order,
	})
	if len(s.batches[shardID]) == ProducerBatchSize {
		for !s.exchange.shards[shardID].queue.PushBatch(s.batches[shardID]) {
			runtime.Gosched()
		}
		s.batches[shardID] = s.batches[shardID][:0]
	}
}

func (s *Submitter) Cancel(symbolID int32, accountID AccountID, orderID OrderID) {
	shardID, ok := s.shardFor(symbolID, -1)
	if !ok {
		return
	}
	s.ensureBatch(shardID)
	s.batches[shardID] = append(s.batches[shardID], Command{
		Type:      CmdCancel,
		OrderID:   orderID,
		AccountID: accountID,
		SymbolID:  symbolID,
	})
	if len(s.batches[shardID]) == ProducerBatchSize {
		for !s.exchange.shards[shardID].queue.PushBatch(s.batches[shardID]) {
			runtime.Gosched()
		}
		s.batches[shardID] = s.batches[shardID][:0]
	}
}

func (s *Submitter) Flush() {
	for i := range s.batches {
		if len(s.batches[i]) > 0 {
			for !s.exchange.shards[i].queue.PushBatch(s.batches[i]) {
				runtime.Gosched()
			}
			s.batches[i] = s.batches[i][:0]
		}
	}
}

func (s *Submitter) shardFor(symbolID int32, shardHint int32) (int, bool) {
	if shardHint >= 0 && int(shardHint) < len(s.exchange.shards) {
		return int(shardHint), true
	}
	s.exchange.symbolMu.RLock()
	defer s.exchange.symbolMu.RUnlock()
	if symbolID >= 0 && int(symbolID) < len(s.exchange.symbolIDToShard) {
		return s.exchange.symbolIDToShard[symbolID], true
	}
	return 0, false
}

// QueryBook runs fn against the symbol's book on the goroutine of the shard
// worker that owns it and blocks until fn has returned. This submitter's
// pending batch for that shard is pushed first, so fn observes every command
// this submitter issued before the call (and everything any other producer
// had already pushed to the shard). See Exchange.QueryBook for the contract
// on fn and the meaning of the result.
func (s *Submitter) QueryBook(symbolID int32, fn func(book *OrderBook)) bool {
	shardID, ok := s.shardFor(symbolID, -1)
	if !ok {
		return false
	}
	e := s.exchange
	if e.stopped.Load() {
		return false
	}
	if len(s.batches[shardID]) > 0 {
		for !e.shards[shardID].queue.PushBatch(s.batches[shardID]) {
			select {
			case <-e.workerDone[shardID]:
				return false // nobody left to consume the ring
			default:
			}
			runtime.Gosched()
		}
		s.batches[shardID] = s.batches[shardID][:0]
	}
	return e.queryBookOnShard(shardID, symbolID, fn)
}

// Drain flushes this submitter and waits until all shard queues are empty.
// "Empty" means the workers have popped everything, not that they have
// finished processing the last popped batch; use QueryBook when a caller
// needs to observe the result of its own commands.
func (s *Submitter) Drain() {
	s.Flush()
	for _, shard := range s.exchange.shards {
		for !shard.queue.IsEmpty() {
			time.Sleep(time.Millisecond)
		}
	}
}

func NewExchange(numWorkers int) *Exchange {
	if numWorkers <= 0 {
		numWorkers = runtime.NumCPU()
	}
	if numWorkers == 0 {
		numWorkers = 1
	}

	cbPtr := &atomic.Pointer[TradeCallback]{}

	shards := make([]*Shard, numWorkers)
	for i := 0; i < numWorkers; i++ {
		shards[i] = &Shard{
			queue:            NewRingBuffer[Command](RingBufferCapacity),
			books:            nil,
			matchingStrategy: NewStandardMatchingStrategy(),
			tradeBuffer:      make([]Trade, 0, 256),
			onTrade:          cbPtr,
		}
	}

	e := &Exchange{
		shards:          shards,
		onTrade:         cbPtr,
		symbolNameToID:  make(map[string]int32),
		symbolIDToName:  nil,
		symbolIDToShard: nil,
		pendingQueries:  make(map[uint64]*bookQuery),
	}

	e.workerDone = make([]chan struct{}, numWorkers)
	for i := 0; i < numWorkers; i++ {
		e.workerDone[i] = make(chan struct{})
	}
	for i := 0; i < numWorkers; i++ {
		e.wg.Add(1)
		go workerLoop(e, i, shards[i], e.workerDone[i])
	}
	return e
}

func (e *Exchange) NumShards() int { return len(e.shards) }

// RegisterSymbol returns the id of `symbol`, creating it (and, on its shard's
// worker, its book) on first use. Safe to call from any goroutine.
//
// Ordering guarantee: the CmdRegister for a new symbol is in its shard's ring
// BEFORE the id becomes visible in the symbol table, so no goroutine can
// learn the id and get an Add/Cancel/Query for it into the ring ahead of the
// Register.
//
// Locking: new registrations are serialised by registerMu. The (possibly
// blocking) push of CmdRegister is done with NO symbol-table lock held — the
// worker that has to drain a full ring may be inside a trade callback calling
// GetSymbolName — and the table write lock is taken only afterwards, briefly,
// to publish the new entry.
func (e *Exchange) RegisterSymbol(symbol string, shardID int32) int32 {
	// Fast path: already registered.
	e.symbolMu.RLock()
	id, ok := e.symbolNameToID[symbol]
	e.symbolMu.RUnlock()
	if ok {
		return id
	}

	e.registerMu.Lock()
	defer e.registerMu.Unlock()

	// Re-check: another goroutine may have registered it while we waited.
	// registerMu makes us the only writer, so the id read here stays free
	// until we publish it below.
	e.symbolMu.RLock()
	id, ok = e.symbolNameToID[symbol]
	next := int32(len(e.symbolIDToName))
	e.symbolMu.RUnlock()
	if ok {
		return id
	}

	id = next
	var target int
	if shardID < 0 || int(shardID) >= len(e.shards) {
		target = int(id) % len(e.shards)
	} else {
		target = int(shardID)
	}

	// Enqueue the Register first, holding no table lock. If the worker has
	// already exited (exchange stopped) and its ring is full, give up on the
	// push rather than spin forever: nothing would consume it anyway.
	cmd := Command{Type: CmdRegister, SymbolID: id}
pushRegister:
	for !e.shards[target].queue.Push(cmd) {
		select {
		case <-e.workerDone[target]:
			break pushRegister
		default:
		}
		runtime.Gosched()
	}

	// Only now publish the id.
	e.symbolMu.Lock()
	e.symbolIDToName = append(e.symbolIDToName, symbol)
	e.symbolNameToID[symbol] = id
	e.symbolIDToShard = append(e.symbolIDToShard, target)
	e.symbolMu.Unlock()
	return id
}

func (e *Exchange) GetSymbolName(symbolID int32) string {
	e.symbolMu.RLock()
	defer e.symbolMu.RUnlock()
	if symbolID >= 0 && int(symbolID) < len(e.symbolIDToName) {
		return e.symbolIDToName[symbolID]
	}
	return "UNKNOWN"
}

func (e *Exchange) ShardIDForSymbol(symbolID int32) (int, bool) {
	e.symbolMu.RLock()
	defer e.symbolMu.RUnlock()
	if symbolID >= 0 && int(symbolID) < len(e.symbolIDToShard) {
		return e.symbolIDToShard[symbolID], true
	}
	return 0, false
}

func (e *Exchange) SetTradeCallback(cb TradeCallback) {
	e.onTrade.Store(&cb)
}

func (e *Exchange) Reset() {
	for _, shard := range e.shards {
		shard.queue.PushBlock(Command{Type: CmdReset})
	}
	time.Sleep(20 * time.Millisecond)
}

// Stop asks every worker to exit and waits until they have. Commands still
// sitting in a Submitter's un-flushed batch, or pushed after the stop, are
// not processed. Safe to call more than once.
func (e *Exchange) Stop() {
	if !e.stopped.Swap(true) {
		for _, shard := range e.shards {
			shard.queue.PushBlock(Command{Type: CmdStop})
		}
	}
	e.wg.Wait()
	e.workersExited.Store(true)
}

// QueryBook runs fn against the book of symbolID on the goroutine of the
// shard worker that owns it, and blocks until fn has returned. The request
// travels through the shard's ring like any other command, so fn observes the
// effect of every command pushed to that shard before it. This is the only
// safe way to read a book while the exchange is running.
//
// fn runs on the matching goroutine: it must be read-only, must not keep the
// *OrderBook (or anything reachable from it) after returning, must not block,
// and must not call back into the Exchange. Matching on that shard is paused
// for as long as fn runs.
//
// Returns true once fn has run. Returns false, without running fn, if the
// symbol is unknown, has no book on its shard, or the exchange is stopped (or
// stops before the request is served). It never hangs on a stopped exchange.
//
// A producer that needs to see its own not-yet-flushed commands should use
// Submitter.QueryBook, which flushes them first.
func (e *Exchange) QueryBook(symbolID int32, fn func(book *OrderBook)) bool {
	shardID, ok := e.ShardIDForSymbol(symbolID)
	if !ok {
		return false
	}
	return e.queryBookOnShard(shardID, symbolID, fn)
}

func (e *Exchange) queryBookOnShard(shardID int, symbolID int32, fn func(book *OrderBook)) bool {
	if e.stopped.Load() {
		return false
	}
	q := &bookQuery{fn: fn, done: make(chan bool, 1)}
	e.queryMu.Lock()
	e.nextQueryID++
	id := e.nextQueryID
	e.pendingQueries[id] = q
	e.queryMu.Unlock()

	workerDone := e.workerDone[shardID]
	cmd := Command{Type: CmdQuery, OrderID: OrderID(id), SymbolID: symbolID}
	for !e.shards[shardID].queue.Push(cmd) {
		select {
		case <-workerDone:
			e.takeQuery(id)
			return false
		default:
		}
		runtime.Gosched()
	}

	select {
	case ok := <-q.done:
		return ok
	case <-workerDone:
		// The worker has exited. It may have served the request just before
		// doing so; otherwise the request is dead.
		select {
		case ok := <-q.done:
			return ok
		default:
		}
		e.takeQuery(id)
		return false
	}
}

// takeQuery removes and returns the pending query with this id, or nil.
func (e *Exchange) takeQuery(id uint64) *bookQuery {
	e.queryMu.Lock()
	q := e.pendingQueries[id]
	delete(e.pendingQueries, id)
	e.queryMu.Unlock()
	return q
}

// GetOrderBook returns the OrderBook for a symbol, but only once the exchange
// has been stopped and every worker goroutine has exited; while the exchange
// is running it returns nil, because the book belongs to its shard worker and
// reading it from another goroutine is a data race. Live reads must go
// through QueryBook / Submitter.QueryBook.
func (e *Exchange) GetOrderBook(symbolID int32) *OrderBook {
	if !e.workersExited.Load() {
		return nil
	}
	shardID, ok := e.ShardIDForSymbol(symbolID)
	if !ok {
		return nil
	}
	shard := e.shards[shardID]
	if symbolID < 0 || int(symbolID) >= len(shard.books) {
		return nil
	}
	return shard.books[symbolID]
}

// PrintOrderBook prints the active-order count of one book. While the
// exchange is running the count is taken on the shard worker via QueryBook;
// after Stop() the book is read directly.
func (e *Exchange) PrintOrderBook(symbolID int32) {
	count := 0
	found := e.QueryBook(symbolID, func(b *OrderBook) { count = b.levelActiveCount() })
	if !found {
		if book := e.GetOrderBook(symbolID); book != nil { // stopped: safe to read directly
			count, found = book.levelActiveCount(), true
		}
	}
	if !found {
		fmt.Printf("OrderBook for Symbol ID %d not found.\n", symbolID)
		return
	}
	fmt.Printf("Symbol ID: %d (%s)\n", symbolID, e.GetSymbolName(symbolID))
	fmt.Printf("OrderBook Active Orders: %d\n", count)
}

func (e *Exchange) PrintAllOrderBooks() {
	e.symbolMu.RLock()
	count := len(e.symbolIDToName)
	e.symbolMu.RUnlock()
	for i := 0; i < count; i++ {
		e.PrintOrderBook(int32(i))
	}
}

// PinThread is a best-effort no-op. macOS doesn't honor THREAD_AFFINITY_POLICY
// on Apple Silicon; Linux would require golang.org/x/sys/unix.SchedSetaffinity
// which we keep out of the dep tree.
func PinThread(coreID int32) {
	_ = coreID
}

func workerLoop(e *Exchange, shardID int, shard *Shard, done chan struct{}) {
	defer close(done)
	defer e.wg.Done()
	PinThread(int32(shardID))

	const batchSize = 256
	cmdBuffer := make([]Command, batchSize)

	for {
		count := shard.queue.PopBatch(cmdBuffer)
		if count == 0 {
			runtime.Gosched()
			continue
		}

		shouldExit := false

		for i := 0; i < count; i++ {
			cmd := cmdBuffer[i]
			switch cmd.Type {
			case CmdStop:
				if len(shard.tradeBuffer) > 0 {
					if cb := shard.onTrade.Load(); cb != nil {
						(*cb)(shard.tradeBuffer)
					}
					shard.tradeBuffer = shard.tradeBuffer[:0]
				}
				shouldExit = true
			case CmdRegister:
				idx := int(cmd.SymbolID)
				if len(shard.books) <= idx {
					grow := make([]*OrderBook, idx+1-len(shard.books))
					shard.books = append(shard.books, grow...)
				}
				if shard.books[idx] == nil {
					shard.books[idx] = NewOrderBook()
				}
			case CmdAdd:
				idx := int(cmd.Order.SymbolID)
				if idx < 0 || idx >= len(shard.books) || shard.books[idx] == nil {
					continue
				}
				book := shard.books[idx]
				order := cmd.Order
				// Outcome dropped here — the demo shell has no reject path.
				_ = shard.matchingStrategy.Match(book, &order, &shard.tradeBuffer)
			case CmdCancel:
				idx := int(cmd.SymbolID)
				if idx < 0 || idx >= len(shard.books) || shard.books[idx] == nil {
					continue
				}
				_ = shard.books[idx].CancelOrder(cmd.AccountID, cmd.OrderID)
			case CmdQuery:
				q := e.takeQuery(uint64(cmd.OrderID))
				if q == nil {
					continue
				}
				idx := int(cmd.SymbolID)
				if idx < 0 || idx >= len(shard.books) || shard.books[idx] == nil {
					q.done <- false
					continue
				}
				q.fn(shard.books[idx])
				q.done <- true
			case CmdReset:
				for _, b := range shard.books {
					if b != nil {
						b.Reset()
					}
				}
			}
			if shouldExit {
				break
			}
		}

		if len(shard.tradeBuffer) > 0 {
			if cb := shard.onTrade.Load(); cb != nil {
				(*cb)(shard.tradeBuffer)
			}
			shard.tradeBuffer = shard.tradeBuffer[:0]
		}

		if shouldExit {
			return
		}
	}
}
