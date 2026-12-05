package matchingengine

// TCP server tests. Most drive TcpServer.processRequest directly (no socket);
// the last one goes over a real loopback connection. The concurrent ones are
// meant to be run with -race: GET_BOOK must be answered from the shard
// worker, never by reading the book on the connection goroutine.

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestClient returns a subscriber whose outbound writes are discarded,
// standing in for one TCP connection.
func newTestClient(t *testing.T, id uint64) *subscriber {
	t.Helper()
	server, client := net.Pipe()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := client.Read(buf); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { server.Close(); client.Close() })
	return &subscriber{clientID: id, conn: server}
}

// checkBookReply validates a GET_BOOK reply for a book whose only resting
// orders are bids of qty 1 at bidPrice and asks of qty 1 at askPrice, with at
// most maxAsks asks. Returns the number of asks listed.
func checkBookReply(reply, symbol string, bidPrice, askPrice Price, maxAsks int) (int, error) {
	if !strings.HasSuffix(reply, "\n") {
		return 0, fmt.Errorf("reply not newline-terminated: %q", reply)
	}
	f := strings.Fields(reply)
	if len(f) < 4 || f[0] != "BOOK" || f[1] != symbol || f[2] != "BIDS" {
		return 0, fmt.Errorf("malformed reply: %q", reply)
	}
	asksAt := -1
	for i := 3; i < len(f); i++ {
		if f[i] == "ASKS" {
			asksAt = i
			break
		}
	}
	if asksAt < 0 {
		return 0, fmt.Errorf("no ASKS section: %q", reply)
	}
	bids, asks := f[3:asksAt], f[asksAt+1:]
	if len(bids)%2 != 0 || len(asks)%2 != 0 {
		return 0, fmt.Errorf("odd number of price/qty tokens: %q", reply)
	}
	for i := 0; i < len(bids); i += 2 {
		if bids[i] != fmt.Sprint(bidPrice) || bids[i+1] != "1" {
			return 0, fmt.Errorf("unexpected bid %s %s in %q", bids[i], bids[i+1], reply)
		}
	}
	for i := 0; i < len(asks); i += 2 {
		if asks[i] != fmt.Sprint(askPrice) || asks[i+1] != "1" {
			return 0, fmt.Errorf("unexpected ask %s %s", asks[i], asks[i+1])
		}
	}
	if len(asks)/2 > maxAsks {
		return 0, fmt.Errorf("%d asks listed, at most %d ever rest", len(asks)/2, maxAsks)
	}
	return len(asks) / 2, nil
}

func TestTcpGetBookOnNeverSeenSymbolReturnsEmptyBook(t *testing.T) {
	engine := NewExchange(2)
	defer engine.Stop()
	server := NewTcpServer(engine, 0)
	client := newTestClient(t, 1)
	sm := engine.NewSubmitter()
	for i := 0; i < 4; i++ {
		sym := fmt.Sprintf("FRESH%d", i)
		want := "BOOK " + sym + " BIDS ASKS\n"
		if got := server.processRequest(sm, client, "GET_BOOK "+sym); got != want {
			t.Fatalf("GET_BOOK on never-seen symbol: got %q want %q", got, want)
		}
	}
}

// No sleeps between the order and the query: the reply must already contain
// everything this connection submitted, including the first order of a
// brand-new symbol.
func TestTcpGetBookReflectsOwnOrdersImmediately(t *testing.T) {
	engine := NewExchange(2)
	defer engine.Stop()
	server := NewTcpServer(engine, 0)
	client := newTestClient(t, 1)
	sm := engine.NewSubmitter()
	for i := 0; i < 4; i++ {
		sym := fmt.Sprintf("OWN%d", i)
		if got := server.processRequest(sm, client, "BUY "+sym+" 10 50000"); !strings.HasPrefix(got, "ORDER_ACCEPTED_ASYNC ") {
			t.Fatalf("BUY: %q", got)
		}
		if got, want := server.processRequest(sm, client, "GET_BOOK "+sym), "BOOK "+sym+" BIDS 50000 10 ASKS\n"; got != want {
			t.Fatalf("after BUY: got %q want %q", got, want)
		}
		sell := server.processRequest(sm, client, "SELL "+sym+" 5 51000")
		if got, want := server.processRequest(sm, client, "GET_BOOK "+sym), "BOOK "+sym+" BIDS 50000 10 ASKS 51000 5\n"; got != want {
			t.Fatalf("after SELL: got %q want %q", got, want)
		}
		id := strings.TrimSpace(strings.TrimPrefix(sell, "ORDER_ACCEPTED_ASYNC "))
		if got := server.processRequest(sm, client, "CANCEL "+sym+" "+id); got != "CANCEL_REQUEST_SENT\n" {
			t.Fatalf("CANCEL: %q", got)
		}
		if got, want := server.processRequest(sm, client, "GET_BOOK "+sym), "BOOK "+sym+" BIDS 50000 10 ASKS\n"; got != want {
			t.Fatalf("after CANCEL: got %q want %q", got, want)
		}
	}
}

func TestTcpGetBookAfterStopReturnsErrorNoBook(t *testing.T) {
	engine := NewExchange(1)
	server := NewTcpServer(engine, 0)
	client := newTestClient(t, 1)
	sm := engine.NewSubmitter()
	server.processRequest(sm, client, "BUY S 10 50000")
	engine.Stop()

	done := make(chan string, 2)
	go func() {
		done <- server.processRequest(sm, client, "GET_BOOK S")
		done <- server.processRequest(sm, client, "GET_BOOK NEVER_SEEN")
	}()
	for i := 0; i < 2; i++ {
		select {
		case got := <-done:
			if got != "ERROR_NO_BOOK\n" {
				t.Fatalf("GET_BOOK on a stopped exchange: got %q want ERROR_NO_BOOK", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("GET_BOOK hung on a stopped exchange")
		}
	}
}

// Two connections poll GET_BOOK while two others build a deep ask level and
// then empty it, alternately by one sweeping BUY and by cancelling every
// order. Every reply must be a well-formed, self-consistent snapshot.
func TestTcpGetBookConcurrentWithAddsSweepsAndCancels(t *testing.T) {
	const (
		depth        = 40
		minCycles    = 10
		wantReplies  = 300 // keep producing until the readers have this many...
		wantNonEmpty = 50  // ...of which this many listed resting asks
		produceLimit = 20 * time.Second
	)
	engine := NewExchange(2)
	defer engine.Stop()
	server := NewTcpServer(engine, 0)
	maker, taker := newTestClient(t, 1), newTestClient(t, 2)
	smMaker, smTaker := engine.NewSubmitter(), engine.NewSubmitter()
	server.processRequest(smMaker, maker, "BUY X 1 100") // one resting bid throughout

	var stop atomic.Bool
	var replies, nonEmpty atomic.Int64
	var firstProblem atomic.Value
	var wg sync.WaitGroup
	for r := 0; r < 2; r++ {
		wg.Add(1)
		reader := newTestClient(t, uint64(10+r))
		go func() {
			defer wg.Done()
			sm := engine.NewSubmitter()
			for !stop.Load() {
				n, err := checkBookReply(server.processRequest(sm, reader, "GET_BOOK X"), "X", 100, 200, depth)
				if err != nil {
					firstProblem.CompareAndSwap(nil, err.Error())
					return
				}
				replies.Add(1)
				if n > 0 {
					nonEmpty.Add(1)
				}
			}
		}()
	}

	ids := make([]string, 0, depth)
	began := time.Now()
	for c := 0; ; c++ {
		enough := replies.Load() >= wantReplies && nonEmpty.Load() >= wantNonEmpty
		if c >= minCycles && (enough || firstProblem.Load() != nil || time.Since(began) > produceLimit) {
			break
		}
		ids = ids[:0]
		for k := 0; k < depth; k++ {
			r := server.processRequest(smMaker, maker, "SELL X 1 200")
			ids = append(ids, strings.TrimSpace(strings.TrimPrefix(r, "ORDER_ACCEPTED_ASYNC ")))
		}
		if c%2 == 0 {
			server.processRequest(smTaker, taker, fmt.Sprintf("BUY X %d 200", depth)) // sweep
		} else {
			for _, id := range ids {
				server.processRequest(smMaker, maker, "CANCEL X "+id)
			}
		}
	}
	// The maker's own view after its last command: only the bid is left.
	final := server.processRequest(smMaker, maker, "GET_BOOK X")
	stop.Store(true)
	wg.Wait()

	if p := firstProblem.Load(); p != nil {
		t.Fatalf("bad GET_BOOK reply under concurrent flow: %v", p)
	}
	if final != "BOOK X BIDS 100 1 ASKS\n" {
		t.Fatalf("final book: %q", final)
	}
	if replies.Load() < wantReplies || nonEmpty.Load() < wantNonEmpty {
		t.Fatalf("too little overlap to mean anything: %d replies, %d with resting asks", replies.Load(), nonEmpty.Load())
	}
	t.Logf("%d consistent GET_BOOK replies, %d with resting asks", replies.Load(), nonEmpty.Load())
}

// The same shape over a real loopback socket against TcpServer.Start(): one
// connection rests and cancels asks, another polls GET_BOOK. A crash in a
// connection goroutine would take the whole test binary down.
func TestTcpServerLoopbackGetBookUnderConcurrentFlow(t *testing.T) {
	const (
		depth    = 40
		getBooks = 300
	)
	engine := NewExchange(1)
	defer engine.Stop()
	server := NewTcpServer(engine, 0) // port 0: the OS picks a free one
	if err := server.Start(); err != nil {
		t.Skipf("cannot listen on loopback: %v", err)
	}
	defer server.Stop()
	addr := fmt.Sprintf("127.0.0.1:%d", server.listener.Addr().(*net.TCPAddr).Port)

	dial := func() (net.Conn, *bufio.Reader) {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Skipf("cannot dial loopback: %v", err)
		}
		_ = c.SetDeadline(time.Now().Add(60 * time.Second))
		t.Cleanup(func() { c.Close() })
		return c, bufio.NewReader(c)
	}
	request := func(c net.Conn, r *bufio.Reader, line string) (string, error) {
		if _, err := fmt.Fprintf(c, "%s\n", line); err != nil {
			return "", err
		}
		return r.ReadString('\n')
	}

	makerConn, makerR := dial()
	if got, err := request(makerConn, makerR, "BUY X 1 100"); err != nil || !strings.HasPrefix(got, "ORDER_ACCEPTED_ASYNC ") {
		t.Fatalf("BUY: %q %v", got, err)
	}

	var stop atomic.Bool
	makerErr := make(chan error, 1)
	go func() {
		ids := make([]string, 0, depth)
		for !stop.Load() {
			ids = ids[:0]
			for k := 0; k < depth; k++ {
				got, err := request(makerConn, makerR, "SELL X 1 200")
				if err != nil {
					makerErr <- err
					return
				}
				ids = append(ids, strings.TrimSpace(strings.TrimPrefix(got, "ORDER_ACCEPTED_ASYNC ")))
			}
			for _, id := range ids {
				if _, err := request(makerConn, makerR, "CANCEL X "+id); err != nil {
					makerErr <- err
					return
				}
			}
		}
		makerErr <- nil
	}()

	readerConn, readerR := dial()
	nonEmpty := 0
	for i := 0; i < getBooks; i++ {
		got, err := request(readerConn, readerR, "GET_BOOK X")
		if err != nil {
			t.Fatalf("server connection died after %d GET_BOOKs: %v", i, err)
		}
		n, err := checkBookReply(got, "X", 100, 200, depth)
		if err != nil {
			t.Fatalf("GET_BOOK #%d: %v", i, err)
		}
		if n > 0 {
			nonEmpty++
		}
	}
	stop.Store(true)
	if err := <-makerErr; err != nil {
		t.Fatalf("maker connection failed: %v", err)
	}
	// Fresh symbol over the wire: empty book line, not ERROR_NO_BOOK.
	if got, err := request(readerConn, readerR, "GET_BOOK NEVER_SEEN"); err != nil || got != "BOOK NEVER_SEEN BIDS ASKS\n" {
		t.Fatalf("GET_BOOK NEVER_SEEN: %q %v", got, err)
	}
	t.Logf("%d GET_BOOKs answered over loopback, %d with resting asks", getBooks, nonEmpty)
}
