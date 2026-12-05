package matchingengine

type (
	OrderID  uint64
	Price    int64
	Quantity uint32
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

type Order struct {
	ID            OrderID
	Price         Price
	ClientOrderID uint64
	SymbolID      int32
	Quantity      Quantity
	// Intrusive doubly-linked-list slot pointers used by PriceLevel's
	// free-list overlay. -1 means "no neighbor". Meaningless while the
	// order is in transit through a Command/ringBuffer; set during AddOrder.
	Next      int32
	Prev      int32
	Side      OrderSide
	OrderType OrderType
	Active    bool
}

func NewOrder(id OrderID, clientOrderID uint64, symbolID int32, side OrderSide,
	orderType OrderType, price Price, quantity Quantity) Order {
	return Order{
		ID:            id,
		Price:         price,
		ClientOrderID: clientOrderID,
		SymbolID:      symbolID,
		Quantity:      quantity,
		Next:          -1,
		Prev:          -1,
		Side:          side,
		OrderType:     orderType,
		Active:        true,
	}
}

type Trade struct {
	SymbolID     int32
	Price        Price
	Quantity     Quantity
	MakerOrderID OrderID
	TakerOrderID OrderID
}

func NewTrade(maker, taker OrderID, symbolID int32, price Price, qty Quantity) Trade {
	return Trade{
		SymbolID:     symbolID,
		Price:        price,
		Quantity:     qty,
		MakerOrderID: maker,
		TakerOrderID: taker,
	}
}
