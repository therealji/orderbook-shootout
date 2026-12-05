package matchingengine

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

type subscriber struct {
	clientID uint64
	conn     net.Conn
	mu       sync.Mutex // serializes writes to this conn
}

func (s *subscriber) write(msg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.conn.Write([]byte(msg))
	return err
}

type TcpServer struct {
	exchange     *Exchange
	port         int
	running      atomic.Bool
	listener     net.Listener
	subsMu       sync.Mutex
	subsBySymbol map[string][]*subscriber
	nextOrderID  atomic.Uint64
	nextClientID atomic.Uint64
}

func NewTcpServer(exchange *Exchange, port int) *TcpServer {
	s := &TcpServer{
		exchange:     exchange,
		port:         port,
		subsBySymbol: make(map[string][]*subscriber),
	}
	s.nextOrderID.Store(1)

	// Wire trade callback to broadcast to subscribers.
	exchange.SetTradeCallback(func(trades []Trade) {
		s.broadcast(trades)
	})

	return s
}

func (s *TcpServer) Start() error {
	addr := fmt.Sprintf(":%d", s.port)
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.listener = l
	s.running.Store(true)
	fmt.Printf("Server started on port %d\n", s.port)

	go s.acceptLoop()
	return nil
}

func (s *TcpServer) Stop() {
	s.running.Store(false)
	if s.listener != nil {
		_ = s.listener.Close()
	}
}

func (s *TcpServer) acceptLoop() {
	for s.running.Load() {
		conn, err := s.listener.Accept()
		if err != nil {
			if s.running.Load() {
				fmt.Printf("Error accepting connection: %v\n", err)
			}
			return
		}
		fmt.Printf("New connection from %s\n", conn.RemoteAddr())
		go s.handleClient(conn)
	}
}

func (s *TcpServer) handleClient(conn net.Conn) {
	clientID := s.nextClientID.Add(1)
	sub := &subscriber{clientID: clientID, conn: conn}

	submitter := s.exchange.NewSubmitter()
	defer submitter.Flush()
	defer s.removeSubscriber(clientID)
	defer conn.Close()

	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if err != io.EOF {
				// silent on errors; just terminate
			}
			break
		}
		request := strings.TrimSpace(line)
		if request == "" {
			continue
		}
		response := s.processRequest(submitter, sub, request)
		if err := sub.write(response); err != nil {
			break
		}
	}
}

func (s *TcpServer) processRequest(submitter *Submitter, sub *subscriber, request string) string {
	tokens := strings.Fields(request)
	if len(tokens) == 0 {
		return "UNKNOWN_COMMAND\n"
	}
	command := tokens[0]

	switch command {
	case "BUY", "SELL":
		if len(tokens) < 4 {
			return "UNKNOWN_COMMAND\n"
		}
		symbol := tokens[1]
		quantity, _ := strconv.ParseUint(tokens[2], 10, 32)
		priceInt, _ := strconv.ParseInt(tokens[3], 10, 64)
		// Optional trailing token: account id. Defaults to the connection's
		// client id so STP has a stable account key for demo clients.
		accountID := AccountID(sub.clientID)
		if len(tokens) >= 5 {
			acct, _ := strconv.ParseUint(tokens[4], 10, 64)
			accountID = AccountID(acct)
		}
		side := Buy
		if command == "SELL" {
			side = Sell
		}
		id := s.nextOrderID.Add(1) - 1
		symbolID := s.exchange.RegisterSymbol(symbol, -1)
		order := NewOrder(OrderID(id), accountID, symbolID, side, Limit, Price(priceInt), Quantity(quantity))
		submitter.Submit(order, -1)
		// Flush immediately so single-order TCP submits are not lost.
		submitter.Flush()
		return fmt.Sprintf("ORDER_ACCEPTED_ASYNC %d\n", id)

	case "CANCEL":
		if len(tokens) < 3 {
			return "UNKNOWN_COMMAND\n"
		}
		symbol := tokens[1]
		id, _ := strconv.ParseUint(tokens[2], 10, 64)
		accountID := AccountID(sub.clientID)
		if len(tokens) >= 4 {
			acct, _ := strconv.ParseUint(tokens[3], 10, 64)
			accountID = AccountID(acct)
		}
		symbolID := s.exchange.RegisterSymbol(symbol, -1)
		submitter.Cancel(symbolID, accountID, OrderID(id))
		submitter.Flush()
		return "CANCEL_REQUEST_SENT\n"

	case "PRINT":
		return "PRINT_REQUESTED_CHECK_SERVER_LOGS\n"

	case "SUBSCRIBE":
		if len(tokens) < 2 {
			return "UNKNOWN_COMMAND\n"
		}
		symbol := tokens[1]
		s.subsMu.Lock()
		s.subsBySymbol[symbol] = append(s.subsBySymbol[symbol], sub)
		s.subsMu.Unlock()
		return fmt.Sprintf("SUBSCRIBED %s\n", symbol)

	case "GET_BOOK":
		if len(tokens) < 2 {
			return "UNKNOWN_COMMAND\n"
		}
		symbol := tokens[1]
		// A never-seen symbol is registered here and answers with the empty
		// book line.
		symbolID := s.exchange.RegisterSymbol(symbol, -1)
		// The book belongs to its shard worker, so it is formatted ON that
		// worker: the request is queued behind everything this connection
		// (and anyone else) has already pushed to the shard, and the reply
		// is a consistent snapshot. Nothing is read from this goroutine.
		var reply string
		if !submitter.QueryBook(symbolID, func(book *OrderBook) {
			reply = formatBook(symbol, book)
		}) {
			return "ERROR_NO_BOOK\n" // exchange stopped
		}
		return reply

	default:
		return "UNKNOWN_COMMAND\n"
	}
}

// formatBook renders the GET_BOOK reply. It reads the book directly, so it
// must only be called on the goroutine that owns the book (the shard worker,
// via QueryBook) or after the exchange has stopped.
func formatBook(symbol string, book *OrderBook) string {
	var sb strings.Builder
	sb.WriteString("BOOK ")
	sb.WriteString(symbol)
	sb.WriteString(" BIDS")

	// appendLevel writes every resting order at one level and reports
	// whether it wrote any.
	appendLevel := func(level *PriceLevel) bool {
		hasActive := false
		slot := level.HeadSlot
		for slot >= 0 {
			o := &level.Orders[slot]
			if o.Quantity > 0 {
				sb.WriteString(" ")
				sb.WriteString(strconv.FormatInt(int64(o.Price), 10))
				sb.WriteString(" ")
				sb.WriteString(strconv.FormatUint(uint64(o.Quantity), 10))
				hasActive = true
			}
			slot = o.Next
		}
		return hasActive
	}

	// Hop from one non-empty level to the next with the price bitset rather
	// than probing every price: this runs on the matching goroutine.
	p := book.BestBid()
	levels := 0
	for p > 0 && levels < 20 {
		np := book.BidMask().FindFirstSetDown(uint64(p))
		if np >= MaxPrice || np == 0 {
			break
		}
		p = Price(np)
		if appendLevel(book.Level(p, Buy)) {
			levels++
		}
		p--
	}

	sb.WriteString(" ASKS")
	p = book.BestAsk()
	levels = 0
	for p != -1 && int64(p) < int64(MaxPrice) && levels < 20 {
		np := book.AskMask().FindFirstSet(uint64(p))
		if np >= MaxPrice {
			break
		}
		p = Price(np)
		if appendLevel(book.Level(p, Sell)) {
			levels++
		}
		p++
	}

	sb.WriteString("\n")
	return sb.String()
}

func (s *TcpServer) removeSubscriber(clientID uint64) {
	s.subsMu.Lock()
	defer s.subsMu.Unlock()
	for sym, list := range s.subsBySymbol {
		filtered := list[:0]
		for _, sub := range list {
			if sub.clientID != clientID {
				filtered = append(filtered, sub)
			}
		}
		s.subsBySymbol[sym] = filtered
	}
}

func (s *TcpServer) broadcast(trades []Trade) {
	for _, t := range trades {
		symbol := s.exchange.GetSymbolName(t.SymbolID)
		msg := fmt.Sprintf("TRADE %s %d %d\n", symbol, t.Price, t.Quantity)
		s.subsMu.Lock()
		list := append([]*subscriber(nil), s.subsBySymbol[symbol]...)
		s.subsMu.Unlock()
		for _, sub := range list {
			_ = sub.write(msg)
		}
	}
}
