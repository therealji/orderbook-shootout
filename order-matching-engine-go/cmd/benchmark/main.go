package main

import (
	"bufio"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	me "github.com/therealji/orderbook-shootout/order-matching-engine-go/internal/matchingengine"
)

const (
	verifyOrderCount        = 100_000
	verifyPrice             = me.Price(100)
	standardOrdersPerThread = 10_000_000
	standardPoolSize        = 200_000
	standardRuns            = 10
	numSymbols              = 10
	warmupOrdersPerThread   = 200_000
	warmupSpin              = 100_000_000
)

// isolatedInt64 is an atomic counter padded so that it never shares a cache
// line with anything else. The workers bump these counters on every trade;
// if one sat next to data the producer goroutines read in their submit loop,
// the two sides would fight over the line and throughput would drop sharply.
// 128 bytes covers Apple Silicon's 128-byte lines as well as x86's 64.
type isolatedInt64 struct {
	_ [128]byte
	atomic.Int64
	_ [128]byte
}

type benchmarkState struct {
	measureLatency  bool
	submissionTimes []int64
	latencies       []int64
	latencyIndex    isolatedInt64
}

// threadOverride is set by --threads N; 0 means "half the logical CPUs".
var threadOverride int

// producerThreads is the number of producer goroutines, which is also the
// number of worker shards.
func producerThreads() int {
	if threadOverride > 0 {
		return threadOverride
	}
	return max(1, runtime.NumCPU()/2)
}

// symbolCount: producer i drives symbol i on shard i, so there must be at
// least one symbol per producer. Ten are registered when there are fewer
// producers than that. (With a fixed ten, producers beyond the tenth would be
// sending to shards that hold no book for their symbol, and those orders
// would be dropped while still being counted as throughput.)
func symbolCount(numThreads int) int {
	return max(numSymbols, numThreads)
}

func pinThreadWithOffset(threadID int32) {
	me.PinThread(threadID + int32(producerThreads()))
}

// processStart anchors nowNs. time.Since on a time.Now() value reads the
// monotonic clock, so the result has the platform's real resolution
// (time.Now().UnixNano() is the wall clock, which is truncated to whole
// microseconds on macOS) and never goes backwards.
var processStart = time.Now()

// nowNs returns monotonic nanoseconds since process start, plus one so that a
// recorded timestamp is never 0 (0 means "unset" in the submission-time
// tables).
func nowNs() int64 {
	return int64(time.Since(processStart)) + 1
}

func benchmarkWorker(engine *me.Exchange, orders []me.Order, threadID int32, iterations int, state *benchmarkState) {
	pinThreadWithOffset(threadID)
	submitter := engine.NewSubmitter()

	for it := 0; it < iterations; it++ {
		for i := range orders {
			order := orders[i]
			if state != nil && state.measureLatency {
				idx := int(order.ID)
				if idx < len(state.submissionTimes) {
					atomic.StoreInt64(&state.submissionTimes[idx], nowNs())
				}
			}
			submitter.Submit(order, threadID)
		}
	}

	submitter.Drain()
}

func runVerification() {
	fmt.Println()
	fmt.Println("=== Running Deterministic Verification Mode ===")

	numThreads := 2
	engine := me.NewExchange(numThreads)
	defer engine.Stop()

	var totalTrades isolatedInt64
	var totalVolume atomic.Int64

	engine.SetTradeCallback(func(trades []me.Trade) {
		totalTrades.Add(int64(len(trades)))
		for _, t := range trades {
			totalVolume.Add(int64(t.Quantity))
		}
	})

	symbolID := engine.RegisterSymbol("VERIFY", 0)

	buyOrders := make([]me.Order, 0, verifyOrderCount)
	sellOrders := make([]me.Order, 0, verifyOrderCount)
	// Buyers and sellers use distinct accounts so STP (production
	// semantics) never fires and the 100k x 100k determinism check holds.
	const buyAccount = me.AccountID(1)
	const sellAccount = me.AccountID(2)
	for i := uint64(0); i < verifyOrderCount; i++ {
		buyOrders = append(buyOrders, me.NewOrder(me.OrderID(i+1), buyAccount, symbolID, me.Buy, me.Limit, verifyPrice, 1))
		sellOrders = append(sellOrders, me.NewOrder(me.OrderID(i+1+verifyOrderCount), sellAccount, symbolID, me.Sell, me.Limit, verifyPrice, 1))
	}

	fmt.Printf("Submitting %d BUY orders...\n", verifyOrderCount)
	benchmarkWorker(engine, buyOrders, 0, 1, nil)

	time.Sleep(100 * time.Millisecond)

	fmt.Printf("Submitting %d SELL orders...\n", verifyOrderCount)
	benchmarkWorker(engine, sellOrders, 0, 1, nil)
	fmt.Println("Waiting for matching...")
	time.Sleep(2 * time.Second)

	trades := totalTrades.Load()
	vol := totalVolume.Load()

	fmt.Println("Verification Results:")
	fmt.Printf("  Expected Trades: %d\n", verifyOrderCount)
	fmt.Printf("  Actual Trades:   %d\n", trades)
	fmt.Printf("  Expected Volume: %d\n", verifyOrderCount)
	fmt.Printf("  Actual Volume:   %d\n", vol)

	if trades == int64(verifyOrderCount) && vol == int64(verifyOrderCount) {
		fmt.Println("[PASS] Verification Successful!")
	} else {
		fmt.Println("[FAIL] Verification Failed!")
		os.Exit(1)
	}
}

func readCsv(filename string, symbolID int32) []me.Order {
	file, err := os.Open(filename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to open file: %s\n", filename)
		return nil
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var orders []me.Order
	first := true
	var nextID me.OrderID = 1
	for scanner.Scan() {
		line := scanner.Text()
		if first {
			first = false
			continue
		}
		if line == "" {
			continue
		}
		tokens := strings.Split(line, ",")
		if len(tokens) < 5 {
			continue
		}
		typeStr := tokens[1]
		sideStr := tokens[2]
		priceFloat, _ := strconv.ParseFloat(tokens[3], 64)
		qtyFloat, _ := strconv.ParseFloat(tokens[4], 64)
		price := me.Price(priceFloat * 100.0)
		qty := me.Quantity(qtyFloat * 10000.0)
		if qty == 0 {
			qty = 1
		}
		side := me.Buy
		if sideStr != "B" {
			side = me.Sell
		}
		if typeStr == "C" {
			continue
		}
		// Unique account per order: STP is exercised but never fires.
		orders = append(orders, me.NewOrder(nextID, me.AccountID(nextID), symbolID, side, me.Limit, price, qty))
		nextID++
	}
	fmt.Printf("Loaded %d orders from %s\n", len(orders), filename)
	return orders
}

func runReplay(filename string) {
	fmt.Println("=== Running Replay Mode ===")
	fmt.Printf("Loading market data from %s...\n", filename)

	engine := me.NewExchange(1)
	defer engine.Stop()

	symbolID := engine.RegisterSymbol("REPLAY", 0)

	orders := readCsv(filename, symbolID)
	if len(orders) == 0 {
		fmt.Fprintln(os.Stderr, "No orders loaded. Exiting.")
		return
	}

	fmt.Printf("Starting replay of %d orders...\n", len(orders))

	iterations := 10_000_000 / len(orders)
	if iterations < 1 {
		iterations = 1
	}

	fmt.Printf("Replaying dataset %d times (%d total ops)...\n", iterations, len(orders)*iterations)

	start := time.Now()
	benchmarkWorker(engine, orders, 0, iterations, nil)
	elapsed := time.Since(start)

	totalOps := int64(len(orders)) * int64(iterations)
	secs := elapsed.Seconds()
	tput := int64(float64(totalOps) / secs)

	fmt.Println("Replay Complete:")
	fmt.Printf("  Time: %vs\n", secs)
	fmt.Printf("  Total Ops: %d\n", totalOps)
	fmt.Printf("  Throughput: %d orders/sec\n", tput)
}

// threadRng: SplitMix64 for cheap, fast, deterministic uniform sampling
type threadRng struct {
	state uint64
}

func newThreadRng(seed uint64) *threadRng {
	return &threadRng{state: seed + 0x9E3779B97F4A7C15}
}

func (r *threadRng) next() uint64 {
	r.state += 0x9E3779B97F4A7C15
	z := r.state
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func (r *threadRng) uniformInclusive(low, high uint64) uint64 {
	if high <= low {
		return low
	}
	rng := high - low + 1
	return low + r.next()%rng
}

func runStandard(measureLatency bool) {
	numThreads := producerThreads()
	symbols := symbolCount(numThreads)

	ordersPerThread := int64(standardOrdersPerThread)
	poolSize := int64(standardPoolSize)
	iterations := int(ordersPerThread / poolSize)
	totalOrders := int64(numThreads) * ordersPerThread

	fmt.Printf("Running Warmup Phase with %d threads...\n", numThreads)
	{
		warmup := me.NewExchange(numThreads)
		var spin int64
		for k := int64(0); k < warmupSpin; k++ {
			spin += k
		}
		runtime.KeepAlive(spin)

		var wg sync.WaitGroup
		for i := 0; i < numThreads; i++ {
			wg.Add(1)
			id := int32(i)
			go func() {
				defer wg.Done()
				submitter := warmup.NewSubmitter()
				symID := warmup.RegisterSymbol("WARMUP", 0)
				for j := uint64(0); j < warmupOrdersPerThread; j++ {
					order := me.NewOrder(me.OrderID(j), 0, symID, me.Buy, me.Limit, 100, 1)
					submitter.Submit(order, id)
				}
				submitter.Flush()
			}()
		}
		wg.Wait()
		warmup.Stop()
	}
	fmt.Println("Warmup complete.")

	fmt.Printf("Preparing benchmark with %d threads...\n", numThreads)
	if measureLatency {
		fmt.Println("Latency measurement ENABLED (expect lower throughput).")
	} else {
		fmt.Println("Latency measurement DISABLED (max throughput).")
	}
	fmt.Println("Pre-generating orders...")

	var state *benchmarkState
	if measureLatency {
		state = &benchmarkState{
			measureLatency:  true,
			submissionTimes: make([]int64, totalOrders+1),
			latencies:       make([]int64, totalOrders),
		}
	}

	threadOrders := make([][]me.Order, numThreads)
	for i := 0; i < numThreads; i++ {
		pool := make([]me.Order, 0, poolSize)
		rng := newThreadRng(uint64(i))
		for j := int64(0); j < poolSize; j++ {
			sideVal := rng.uniformInclusive(0, 1)
			side := me.Buy
			if sideVal == 1 {
				side = me.Sell
			}
			price := me.Price(rng.uniformInclusive(10000, 10020))
			qty := me.Quantity(rng.uniformInclusive(1, 100))
			id := me.OrderID(uint64(i)*uint64(poolSize) + uint64(j) + 1)
			symbolID := int32(i % symbols)
			// Account = order id: unique per pool entry, so STP is exercised
			// but never fires and the matched flow equals the pre-parity run.
			pool = append(pool, me.NewOrder(id, me.AccountID(id), symbolID, side, me.Limit, price, qty))
		}
		threadOrders[i] = pool
	}

	fmt.Println("Starting benchmark (10 runs)....")

	throughputs := make([]int64, 0, standardRuns)

	engine := me.NewExchange(numThreads)
	for s := 0; s < symbols; s++ {
		engine.RegisterSymbol(fmt.Sprintf("SYM-%d", s), -1)
	}

	for run := 0; run < standardRuns; run++ {
		if run > 0 {
			engine.Reset()
		}

		var totalTrades isolatedInt64
		if state != nil {
			state.latencyIndex.Store(0)
		}

		engine.SetTradeCallback(func(trades []me.Trade) {
			totalTrades.Add(int64(len(trades)))
			if state != nil && state.measureLatency {
				n := nowNs()
				for _, trade := range trades {
					takerIdx := int(trade.TakerOrderID)
					if takerIdx >= len(state.submissionTimes) {
						continue
					}
					submitTime := atomic.LoadInt64(&state.submissionTimes[takerIdx])
					if submitTime > 0 {
						idx := state.latencyIndex.Add(1) - 1
						if idx < int64(len(state.latencies)) {
							atomic.StoreInt64(&state.latencies[idx], n-submitTime)
						}
					}
				}
			}
		})

		start := time.Now()

		var wg sync.WaitGroup
		for i := 0; i < numThreads; i++ {
			wg.Add(1)
			i := i
			go func() {
				defer wg.Done()
				benchmarkWorker(engine, threadOrders[i], int32(i), iterations, state)
			}()
		}
		wg.Wait()

		elapsed := time.Since(start)
		secs := elapsed.Seconds()
		tput := int64(float64(totalOrders) / secs)
		throughputs = append(throughputs, tput)

		totalWaitNs := int64(0)
		avgWaitNs := float64(totalWaitNs) / float64(totalOrders)

		fmt.Printf("Run %d: %v seconds. Throughput: %d orders/second\n", run+1, secs, tput)
		fmt.Printf("  Trades Executed: %d\n", totalTrades.Load())
		fmt.Printf("  Backpressure (Wait): Total=%dns Avg=%vns/order\n", totalWaitNs, avgWaitNs)

		if state != nil && state.measureLatency {
			numLat := int(state.latencyIndex.Load())
			if numLat > len(state.latencies) {
				numLat = len(state.latencies)
			}
			if numLat > 0 {
				sorted := make([]int64, numLat)
				for i := 0; i < numLat; i++ {
					sorted[i] = atomic.LoadInt64(&state.latencies[i])
				}
				sort.Slice(sorted, func(a, b int) bool { return sorted[a] < sorted[b] })
				p50 := sorted[int(float64(numLat)*0.50)]
				p99 := sorted[int(float64(numLat)*0.99)]
				maxLat := sorted[numLat-1]
				var sum int64
				for _, v := range sorted {
					sum += v
				}
				avgLat := sum / int64(numLat)
				fmt.Printf("  Latency (ns): Avg=%d P50=%d P99=%d Max=%d\n", avgLat, p50, p99, maxLat)
			} else {
				fmt.Println("  No trades recorded (latencies).")
			}
		}
	}

	engine.Stop()

	minT, maxT, sumT := throughputs[0], throughputs[0], int64(0)
	for _, t := range throughputs {
		if t < minT {
			minT = t
		}
		if t > maxT {
			maxT = t
		}
		sumT += t
	}
	avgT := sumT / int64(len(throughputs))

	fmt.Println()
	fmt.Println("--- Benchmark Summary (10 Runs) ---")
	fmt.Printf("Average Throughput: %d orders/second\n", avgT)
	fmt.Printf("Minimum Throughput: %d orders/second\n", minT)
	fmt.Printf("Maximum Throughput: %d orders/second\n", maxT)
}

func runRateCurve() {
	fmt.Println("target_rate,actual_throughput,trades,avg_lat_ns,p50_lat_ns,p99_lat_ns,max_lat_ns,sample_count")

	rates := []int64{
		1_000_000, 2_000_000, 5_000_000, 10_000_000, 20_000_000,
		40_000_000, 60_000_000, 80_000_000, 100_000_000,
		120_000_000, 140_000_000, 160_000_000, 180_000_000, 200_000_000,
	}

	numThreads := producerThreads()
	symbols := symbolCount(numThreads)
	fmt.Fprintf(os.Stderr, "Running rate-curve benchmark with %d threads...\n", numThreads)

	const maxOrdersPerTest = int64(10_000_000)
	maxOrdersPerThread := maxOrdersPerTest / int64(numThreads)
	const maxDurationPerTest = 1.0
	const poolSize = int64(200_000)
	const paceBatch = int64(256)

	// Pre-generate order pool
	threadOrders := make([][]me.Order, numThreads)
	for i := 0; i < numThreads; i++ {
		pool := make([]me.Order, 0, poolSize)
		rng := newThreadRng(uint64(i))
		for j := int64(0); j < poolSize; j++ {
			sideVal := rng.uniformInclusive(0, 1)
			side := me.Buy
			if sideVal == 1 {
				side = me.Sell
			}
			price := me.Price(rng.uniformInclusive(10000, 10020))
			qty := me.Quantity(rng.uniformInclusive(1, 100))
			symbolID := int32(i % symbols)
			// Unique account per pool entry (entries have a fixed side, so a
			// reused entry can never self-cross): STP never fires.
			account := me.AccountID(uint64(i)*uint64(poolSize) + uint64(j) + 1)
			pool = append(pool, me.NewOrder(0, account, symbolID, side, me.Limit, price, qty))
		}
		threadOrders[i] = pool
	}

	submissionTimes := make([]int64, maxOrdersPerTest+1)
	latencies := make([]int64, maxOrdersPerTest)
	var latencyIndex isolatedInt64

	// Warmup
	fmt.Fprintln(os.Stderr, "Warmup...")
	{
		warmup := me.NewExchange(numThreads)
		var wg sync.WaitGroup
		for i := 0; i < numThreads; i++ {
			wg.Add(1)
			id := int32(i)
			go func() {
				defer wg.Done()
				submitter := warmup.NewSubmitter()
				sym := warmup.RegisterSymbol("WARMUP", 0)
				for j := uint64(0); j < 200_000; j++ {
					submitter.Submit(me.NewOrder(me.OrderID(j), 0, sym, me.Buy, me.Limit, 100, 1), id)
				}
				submitter.Flush()
			}()
		}
		wg.Wait()
		warmup.Stop()
	}

	engine := me.NewExchange(numThreads)
	for s := 0; s < symbols; s++ {
		engine.RegisterSymbol(fmt.Sprintf("SYM-%d", s), -1)
	}

	for _, targetRate := range rates {
		engine.Reset()

		for i := range submissionTimes {
			atomic.StoreInt64(&submissionTimes[i], 0)
		}
		latencyIndex.Store(0)
		var totalTrades isolatedInt64

		engine.SetTradeCallback(func(trades []me.Trade) {
			totalTrades.Add(int64(len(trades)))
			n := nowNs()
			for _, trade := range trades {
				idx := int(trade.TakerOrderID)
				if idx > int(maxOrdersPerTest) {
					continue
				}
				submitTime := atomic.LoadInt64(&submissionTimes[idx])
				if submitTime > 0 {
					li := latencyIndex.Add(1) - 1
					if li < int64(len(latencies)) {
						atomic.StoreInt64(&latencies[li], n-submitTime)
					}
				}
			}
		})

		perThreadRate := targetRate / int64(numThreads)
		if perThreadRate < 1 {
			perThreadRate = 1
		}
		targetOrders := int64(float64(perThreadRate) * maxDurationPerTest)
		perThreadOrders := targetOrders
		if perThreadOrders > maxOrdersPerThread {
			perThreadOrders = maxOrdersPerThread
		}
		if perThreadOrders < 1 {
			perThreadOrders = 1
		}

		start := time.Now()
		var wg sync.WaitGroup
		for i := 0; i < numThreads; i++ {
			wg.Add(1)
			i := i
			go func() {
				defer wg.Done()
				submitter := engine.NewSubmitter()
				tStart := time.Now()
				batchDeltaNs := float64(paceBatch) * 1e9 / float64(perThreadRate)
				idOffset := int64(i) * maxOrdersPerThread
				j := int64(0)
				batchIdx := int64(0)
				for j < perThreadOrders {
					targetTime := tStart.Add(time.Duration(float64(batchIdx) * batchDeltaNs))
					for time.Now().Before(targetTime) {
						// spin
					}
					burstEnd := j + paceBatch
					if burstEnd > perThreadOrders {
						burstEnd = perThreadOrders
					}
					for j < burstEnd {
						order := threadOrders[i][j%poolSize]
						order.ID = me.OrderID(idOffset + j + 1)
						if int64(order.ID) > maxOrdersPerTest {
							j++
							continue
						}
						atomic.StoreInt64(&submissionTimes[order.ID], nowNs())
						submitter.Submit(order, int32(i))
						j++
					}
					batchIdx++
				}
				submitter.Drain()
			}()
		}
		wg.Wait()
		elapsed := time.Since(start).Seconds()
		totalOrders := int64(numThreads) * perThreadOrders
		actualTput := int64(float64(totalOrders) / elapsed)

		numLats := latencyIndex.Load()
		if numLats > int64(len(latencies)) {
			numLats = int64(len(latencies))
		}
		var p50, p99, maxLat, avg int64
		if numLats > 0 {
			sorted := make([]int64, numLats)
			for i := int64(0); i < numLats; i++ {
				sorted[i] = atomic.LoadInt64(&latencies[i])
			}
			sort.Slice(sorted, func(a, b int) bool { return sorted[a] < sorted[b] })
			p50 = sorted[int(float64(numLats)*0.50)]
			p99 = sorted[int(float64(numLats)*0.99)]
			maxLat = sorted[numLats-1]
			var sum int64
			for _, v := range sorted {
				sum += v
			}
			avg = sum / numLats
		}

		fmt.Printf("%d,%d,%d,%d,%d,%d,%d,%d\n",
			targetRate, actualTput, totalTrades.Load(),
			avg, p50, p99, maxLat, numLats)
		fmt.Fprintf(os.Stderr, "  target=%d actual=%d p99=%dns trades=%d\n",
			targetRate, actualTput, p99, totalTrades.Load())
	}

	engine.Stop()
}

func runMemoryCurve() {
	fmt.Println("chaff_count,p50_match_lat_ns,p99_match_lat_ns,max_match_lat_ns,avg_match_lat_ns,trials")
	fmt.Fprintln(os.Stderr, "Running memory-curve benchmark...")

	chaffCounts := []int{0, 100, 500, 1000, 5000, 10000, 20000, 50000}
	const kTrials = 30
	const price = me.Price(10000)
	const maxIDs = uint64(5_000_000)

	submissionTimes := make([]int64, maxIDs)
	latencyBuf := make([]int64, kTrials*4)
	var latencyIndex isolatedInt64

	engine := me.NewExchange(1)
	defer engine.Stop()
	sym := engine.RegisterSymbol("MEM", 0)

	engine.SetTradeCallback(func(trades []me.Trade) {
		n := nowNs()
		for _, t := range trades {
			tid := uint64(t.TakerOrderID)
			if tid >= maxIDs {
				continue
			}
			submitTime := atomic.LoadInt64(&submissionTimes[tid])
			if submitTime > 0 {
				idx := latencyIndex.Add(1) - 1
				if idx < int64(len(latencyBuf)) {
					atomic.StoreInt64(&latencyBuf[idx], n-submitTime)
				}
			}
		}
	})

	var nextID uint64 = 1

	for _, chaffCount := range chaffCounts {
		trials := make([]int64, 0, kTrials)

		for trial := 0; trial < kTrials; trial++ {
			engine.Reset()

			// Bookend 1: persistent ask
			// Asks (bookends + chaff) on account 1, the big bid on account 2 —
			// so the match is never STP-blocked.
			const askAccount = me.AccountID(1)
			askFirst := nextID
			nextID++
			submitter := engine.NewSubmitter()
			submitter.Submit(me.NewOrder(me.OrderID(askFirst), askAccount, sym, me.Sell, me.Limit, price, 1), -1)

			for i := 0; i < chaffCount; i++ {
				chaff := nextID
				nextID++
				submitter.Submit(me.NewOrder(me.OrderID(chaff), askAccount, sym, me.Sell, me.Limit, price, 1), -1)
				submitter.Cancel(sym, askAccount, me.OrderID(chaff))
			}

			askLast := nextID
			nextID++
			submitter.Submit(me.NewOrder(me.OrderID(askLast), askAccount, sym, me.Sell, me.Limit, price, 1), -1)
			submitter.Drain()

			latencyIndex.Store(0)
			bid := nextID
			nextID++
			if bid >= maxIDs {
				fmt.Fprintln(os.Stderr, "  ran out of submission_times slots")
				break
			}
			atomic.StoreInt64(&submissionTimes[bid], nowNs())
			submitter.Submit(me.NewOrder(me.OrderID(bid), 2, sym, me.Buy, me.Limit, price, 2), -1)
			submitter.Drain()

			if latencyIndex.Load() > 0 {
				trials = append(trials, atomic.LoadInt64(&latencyBuf[0]))
			}
			_ = trial
		}

		if len(trials) == 0 {
			fmt.Fprintf(os.Stderr, "  chaff=%d: no samples\n", chaffCount)
			continue
		}

		sort.Slice(trials, func(a, b int) bool { return trials[a] < trials[b] })
		p50 := trials[len(trials)*50/100]
		p99Idx := (len(trials) * 99) / 100
		if p99Idx >= len(trials) {
			p99Idx = len(trials) - 1
		}
		p99 := trials[p99Idx]
		maxLat := trials[len(trials)-1]
		var sum int64
		for _, v := range trials {
			sum += v
		}
		avg := sum / int64(len(trials))

		fmt.Printf("%d,%d,%d,%d,%d,%d\n", chaffCount, p50, p99, maxLat, avg, len(trials))
		fmt.Fprintf(os.Stderr, "  chaff=%d p50=%dns p99=%dns trials=%d\n",
			chaffCount, p50, p99, len(trials))
	}
}

func main() {
	args := os.Args
	verifyMode := false
	measureLatency := false
	rateCurveMode := false
	memoryCurveMode := false

	// Options that must take effect before any mode starts.
	for k, a := range args {
		if a != "--threads" {
			continue
		}
		n := 0
		if k+1 < len(args) {
			n, _ = strconv.Atoi(args[k+1])
		}
		if n < 1 {
			fmt.Fprintln(os.Stderr, "Error: --threads requires a positive number")
			os.Exit(1)
		}
		threadOverride = n
	}

	i := 1
	for i < len(args) {
		arg := args[i]
		switch arg {
		case "--latency", "-l":
			measureLatency = true
		case "--verify", "-v":
			verifyMode = true
		case "--rate-curve":
			rateCurveMode = true
		case "--memory-curve":
			memoryCurveMode = true
		case "--threads":
			// Value is consumed by the pre-scan above.
		case "--replay":
			if i+1 < len(args) {
				runReplay(args[i+1])
				return
			}
			fmt.Fprintln(os.Stderr, "Error: --replay requires a filename")
			os.Exit(1)
		}
		i++
	}

	if memoryCurveMode {
		runMemoryCurve()
		return
	}

	if rateCurveMode {
		runRateCurve()
		return
	}

	if verifyMode {
		runVerification()
		return
	}

	runStandard(measureLatency)
}
