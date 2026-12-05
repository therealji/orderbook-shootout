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
)

type Command struct {
	Type     CommandType
	Order    Order  // for Add
	OrderID  OrderID // for Cancel
	SymbolID int32   // for Cancel, Register
}

type TradeCallback func(trades []Trade)

type Shard struct {
	queue            *RingBuffer[Command]
	books            []*OrderBook // mutated only by this shard's worker (or main thread after Stop)
	matchingStrategy *StandardMatchingStrategy
	tradeBuffer      []Trade
	onTrade          *atomic.Pointer[TradeCallback]
}

type Exchange struct {
	shards         []*Shard
	workers        []chan struct{} // done channels per worker
	wg             sync.WaitGroup
	onTrade        *atomic.Pointer[TradeCallback]
	symbolMu       sync.RWMutex
	symbolNameToID map[string]int32
	symbolIDToName []string
	symbolIDToShard []int
	stopped        atomic.Bool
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

func (s *Submitter) Cancel(symbolID int32, orderID OrderID) {
	shardID, ok := s.shardFor(symbolID, -1)
	if !ok {
		return
	}
	s.ensureBatch(shardID)
	s.batches[shardID] = append(s.batches[shardID], Command{
		Type:     CmdCancel,
		OrderID:  orderID,
		SymbolID: symbolID,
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

// Drain flushes this submitter and waits until all shard queues are empty.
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
	}

	e.workers = make([]chan struct{}, numWorkers)
	for i := 0; i < numWorkers; i++ {
		e.workers[i] = make(chan struct{})
		e.wg.Add(1)
		go workerLoop(e, i, shards[i], e.workers[i])
	}
	return e
}

func (e *Exchange) NumShards() int { return len(e.shards) }

func (e *Exchange) RegisterSymbol(symbol string, shardID int32) int32 {
	e.symbolMu.Lock()
	if existing, ok := e.symbolNameToID[symbol]; ok {
		e.symbolMu.Unlock()
		return existing
	}
	id := int32(len(e.symbolIDToName))
	e.symbolIDToName = append(e.symbolIDToName, symbol)
	e.symbolNameToID[symbol] = id
	var target int
	if shardID < 0 || int(shardID) >= len(e.shards) {
		target = int(id) % len(e.shards)
	} else {
		target = int(shardID)
	}
	e.symbolIDToShard = append(e.symbolIDToShard, target)
	e.symbolMu.Unlock()

	e.shards[target].queue.PushBlock(Command{Type: CmdRegister, SymbolID: id})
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

func (e *Exchange) Stop() {
	if e.stopped.Swap(true) {
		return
	}
	for _, shard := range e.shards {
		shard.queue.PushBlock(Command{Type: CmdStop})
	}
	e.wg.Wait()
}

// GetOrderBook returns the OrderBook for a symbol. SAFETY: caller must ensure
// no worker thread is mutating this book (i.e., call after Stop() or after
// the queue has been drained).
func (e *Exchange) GetOrderBook(symbolID int32) *OrderBook {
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

func (e *Exchange) PrintOrderBook(symbolID int32) {
	book := e.GetOrderBook(symbolID)
	if book == nil {
		fmt.Printf("OrderBook for Symbol ID %d not found.\n", symbolID)
		return
	}
	fmt.Printf("Symbol ID: %d (%s)\n", symbolID, e.GetSymbolName(symbolID))
	book.PrintBook()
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
				shard.matchingStrategy.Match(book, &order, &shard.tradeBuffer)
			case CmdCancel:
				idx := int(cmd.SymbolID)
				if idx < 0 || idx >= len(shard.books) || shard.books[idx] == nil {
					continue
				}
				shard.books[idx].CancelOrder(cmd.OrderID)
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
