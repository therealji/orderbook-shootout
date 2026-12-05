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
	exchange      *Exchange
	port          int
	running       atomic.Bool
	listener      net.Listener
	subsMu        sync.Mutex
	subsBySymbol  map[string][]*subscriber
	nextOrderID   atomic.Uint64
	nextClientID  atomic.Uint64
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
		var clientOrderID uint64
		if len(tokens) >= 5 {
			clientOrderID, _ = strconv.ParseUint(tokens[4], 10, 64)
		}
		side := Buy
		if command == "SELL" {
			side = Sell
		}
		id := s.nextOrderID.Add(1) - 1
		symbolID := s.exchange.RegisterSymbol(symbol, -1)
		order := NewOrder(OrderID(id), clientOrderID, symbolID, side, Limit, Price(priceInt), Quantity(quantity))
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
		symbolID := s.exchange.RegisterSymbol(symbol, -1)
		submitter.Cancel(symbolID, OrderID(id))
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
		symbolID := s.exchange.RegisterSymbol(symbol, -1)
		// Drain to ensure book state reflects all submitted orders so far.
		submitter.Drain()
		book := s.exchange.GetOrderBook(symbolID)
		if book == nil {
			return "ERROR_NO_BOOK\n"
		}
		return formatBook(symbol, book)

	default:
		return "UNKNOWN_COMMAND\n"
	}
}

func formatBook(symbol string, book *OrderBook) string {
	var sb strings.Builder
	sb.WriteString("BOOK ")
	sb.WriteString(symbol)
	sb.WriteString(" BIDS")

	p := book.BestBid()
	levels := 0
	for p > 0 && levels < 20 {
		if book.BidMask().Test(uint64(p)) {
			level := book.Level(p, Buy)
			if level.ActiveCount > 0 {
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
				if hasActive {
					levels++
				}
			}
		}
		p--
	}

	sb.WriteString(" ASKS")
	p = book.BestAsk()
	levels = 0
	if p != -1 {
		for int64(p) < int64(MaxPrice) && levels < 20 {
			if book.AskMask().Test(uint64(p)) {
				level := book.Level(p, Sell)
				if level.ActiveCount > 0 {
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
					if hasActive {
						levels++
					}
				}
			}
			p++
		}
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
