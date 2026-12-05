pub type OrderId = u64;
pub type Price = i64;
pub type Quantity = u32;

#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OrderSide {
    Buy = 0,
    Sell = 1,
}

#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OrderType {
    Limit = 0,
    Market = 1,
}

#[derive(Copy, Clone, Debug)]
#[repr(C)]
pub struct Order {
    pub id: OrderId,
    pub price: Price,
    pub client_order_id: u64,
    pub symbol_id: i32,
    pub quantity: Quantity,
    /// Intrusive doubly-linked-list slot pointers used by PriceLevel's
    /// free-list overlay. -1 means "no neighbor". Meaningless while the
    /// order is in transit through a Command/RingBuffer; set during add_order.
    pub next: i32,
    pub prev: i32,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub active: bool,
}

impl Order {
    #[inline]
    pub fn new(
        id: OrderId,
        client_order_id: u64,
        symbol_id: i32,
        side: OrderSide,
        order_type: OrderType,
        price: Price,
        quantity: Quantity,
    ) -> Self {
        Self {
            id,
            price,
            client_order_id,
            symbol_id,
            quantity,
            next: -1,
            prev: -1,
            side,
            order_type,
            active: true,
        }
    }
}

impl Default for Order {
    fn default() -> Self {
        Self {
            id: 0,
            price: 0,
            client_order_id: 0,
            symbol_id: 0,
            quantity: 0,
            next: -1,
            prev: -1,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            active: true,
        }
    }
}

#[derive(Copy, Clone, Debug)]
#[repr(C)]
pub struct Trade {
    pub symbol_id: i32,
    pub price: Price,
    pub quantity: Quantity,
    pub maker_order_id: OrderId,
    pub taker_order_id: OrderId,
}

impl Trade {
    #[inline]
    pub fn new(
        maker: OrderId,
        taker: OrderId,
        symbol_id: i32,
        price: Price,
        quantity: Quantity,
    ) -> Self {
        Self {
            symbol_id,
            price,
            quantity,
            maker_order_id: maker,
            taker_order_id: taker,
        }
    }
}
