package matchingengine

type (
	OrderID      uint64
	AccountID    uint64
	SubAccountID uint32
	Price        int64
	Quantity     uint32
)

type OrderSide uint8

const (
	Buy  OrderSide = 0
	Sell OrderSide = 1
)

type OrderType uint8

const (
	Limit  OrderType = 0
	Market OrderType = 1
)

// TimeInForce mirrors the production engine:
//
//	GTC: rest residual after partial fill (default for Limit).
//	IOC: cancel residual after partial fill.
//	FOK: fill atomically (pre-walked) or reject the entire order.
//
// Market orders are implicitly IOC; FOK on Market is rejected.
type TimeInForce uint8

const (
	GTC TimeInForce = 0
	IOC TimeInForce = 1
	FOK TimeInForce = 2
)

// StpQualifier is carried on the order but NOT consulted by the matcher:
// cancel-newest is always applied, whatever the qualifier says (StpNone
// included). An aggressor that would match a resting order of its own account
// is cancelled at the collision point; prior fills against other accounts
// stand. This matches production V0, where cancel-newest is the only shipped
// behaviour.
type StpQualifier uint8

const (
	StpNone         StpQualifier = 0
	StpCancelNewest StpQualifier = 1
)

type Order struct {
	// ID must be unique among the orders live in a book at any one time.
	// The engine does not check this; see OrderBook.AddOrder for what a
	// duplicate live id does.
	ID        OrderID
	AccountID AccountID
	// Market BUY cumulative-spend cap: the sum of fill price*qty stops
	// here. 0 means "no cap". Must be 0 for every other order shape —
	// the matcher rejects otherwise.
	MaxCost  int64
	Price    Price
	SymbolID int32
	Quantity Quantity
	// Intrusive doubly-linked-list slot pointers used by PriceLevel's
	// free-list overlay. -1 means "no neighbor". Meaningless while the
	// order is in transit through a Command/ringBuffer; set during AddOrder.
	Next         int32
	Prev         int32
	SubAccountID SubAccountID
	Side         OrderSide
	OrderType    OrderType
	Tif          TimeInForce
	Stp          StpQualifier
	Active       bool
}

func NewOrder(id OrderID, accountID AccountID, symbolID int32, side OrderSide,
	orderType OrderType, price Price, quantity Quantity) Order {
	return Order{
		ID:        id,
		AccountID: accountID,
		Price:     price,
		SymbolID:  symbolID,
		Quantity:  quantity,
		Next:      -1,
		Prev:      -1,
		Side:      side,
		OrderType: orderType,
		Tif:       GTC,
		Stp:       StpCancelNewest,
		Active:    true,
	}
}

// NewOrderTif is NewOrder plus explicit time-in-force and maxCost.
func NewOrderTif(id OrderID, accountID AccountID, symbolID int32, side OrderSide,
	orderType OrderType, price Price, quantity Quantity,
	tif TimeInForce, maxCost int64) Order {
	o := NewOrder(id, accountID, symbolID, side, orderType, price, quantity)
	o.Tif = tif
	o.MaxCost = maxCost
	return o
}

type Trade struct {
	SymbolID     int32
	Price        Price
	Quantity     Quantity
	MakerOrderID OrderID
	TakerOrderID OrderID
	MakerAccount AccountID
	TakerAccount AccountID
	// Sub-accounts of the two parties, carried through so a wrapping
	// ledger can book positions to the correct (account, subAccount)
	// tuple. 0 mirrors production's single-sub-account flows.
	MakerSubAccount SubAccountID
	TakerSubAccount SubAccountID
	MakerSide       OrderSide // resting side; taker is the opposite
}

func NewTrade(maker OrderID, makerAcct AccountID, taker OrderID, takerAcct AccountID,
	symbolID int32, price Price, qty Quantity, makerSide OrderSide,
	makerSub, takerSub SubAccountID) Trade {
	return Trade{
		SymbolID:        symbolID,
		Price:           price,
		Quantity:        qty,
		MakerOrderID:    maker,
		TakerOrderID:    taker,
		MakerAccount:    makerAcct,
		TakerAccount:    takerAcct,
		MakerSubAccount: makerSub,
		TakerSubAccount: takerSub,
		MakerSide:       makerSide,
	}
}
