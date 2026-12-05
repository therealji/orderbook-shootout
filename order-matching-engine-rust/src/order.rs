pub type OrderId = u64;
pub type AccountId = u64;
pub type SubAccountId = u32;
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

/// Time-in-force, mirroring the production engine:
///   Gtc: rest residual after partial fill (default for Limit).
///   Ioc: cancel residual after partial fill.
///   Fok: fill atomically (pre-walked) or reject the entire order.
/// Market orders are implicitly IOC; FOK on Market is rejected.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TimeInForce {
    Gtc = 0,
    Ioc = 1,
    Fok = 2,
}

/// Self-trade prevention qualifier.
///
/// The qualifier is carried on the order but is NOT consulted by the
/// matcher: cancel-newest is always applied, whatever value is set here
/// (including `None`). Cancel-newest means an aggressor that would match
/// its own account's resting order is cancelled at the collision point;
/// prior fills against other accounts stand.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StpQualifier {
    None = 0,
    CancelNewest = 1,
}

#[derive(Copy, Clone, Debug)]
#[repr(C)]
pub struct Order {
    /// Caller-assigned id. Must be unique among the orders live in a book;
    /// the engine does not check this (see `OrderBook::add_order`).
    pub id: OrderId,
    pub account_id: AccountId,
    /// Market BUY cumulative-spend cap: the sum of fill price*qty stops
    /// here. 0 means "no cap". Must be 0 for every other order shape —
    /// the matcher rejects otherwise.
    pub max_cost: i64,
    pub price: Price,
    pub symbol_id: i32,
    pub quantity: Quantity,
    /// Intrusive doubly-linked-list slot pointers used by PriceLevel's
    /// free-list overlay. -1 means "no neighbor". Meaningless while the
    /// order is in transit through a Command/RingBuffer; set during add_order.
    pub next: i32,
    pub prev: i32,
    pub sub_account_id: SubAccountId,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub tif: TimeInForce,
    /// Carried but not consulted: the matcher always applies cancel-newest
    /// (see `StpQualifier`).
    pub stp_qualifier: StpQualifier,
    pub active: bool,
}

impl Order {
    #[inline]
    pub fn new(
        id: OrderId,
        account_id: AccountId,
        symbol_id: i32,
        side: OrderSide,
        order_type: OrderType,
        price: Price,
        quantity: Quantity,
    ) -> Self {
        Self {
            id,
            account_id,
            max_cost: 0,
            price,
            symbol_id,
            quantity,
            next: -1,
            prev: -1,
            sub_account_id: 0,
            side,
            order_type,
            tif: TimeInForce::Gtc,
            stp_qualifier: StpQualifier::CancelNewest,
            active: true,
        }
    }

    /// `new` plus explicit time-in-force and max_cost.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_tif(
        id: OrderId,
        account_id: AccountId,
        symbol_id: i32,
        side: OrderSide,
        order_type: OrderType,
        price: Price,
        quantity: Quantity,
        tif: TimeInForce,
        max_cost: i64,
    ) -> Self {
        let mut o = Self::new(id, account_id, symbol_id, side, order_type, price, quantity);
        o.tif = tif;
        o.max_cost = max_cost;
        o
    }
}

impl Default for Order {
    fn default() -> Self {
        Self {
            id: 0,
            account_id: 0,
            max_cost: 0,
            price: 0,
            symbol_id: 0,
            quantity: 0,
            next: -1,
            prev: -1,
            sub_account_id: 0,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            tif: TimeInForce::Gtc,
            stp_qualifier: StpQualifier::CancelNewest,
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
    pub maker_account: AccountId,
    pub taker_account: AccountId,
    /// Sub-accounts of the two parties, carried through so a wrapping
    /// ledger can book positions to the correct (account, sub_account)
    /// tuple. 0 mirrors production's single-sub-account flows.
    pub maker_sub_account: SubAccountId,
    pub taker_sub_account: SubAccountId,
    /// Resting side; the taker is the opposite.
    pub maker_side: OrderSide,
}

impl Trade {
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        maker: OrderId,
        maker_account: AccountId,
        taker: OrderId,
        taker_account: AccountId,
        symbol_id: i32,
        price: Price,
        quantity: Quantity,
        maker_side: OrderSide,
        maker_sub_account: SubAccountId,
        taker_sub_account: SubAccountId,
    ) -> Self {
        Self {
            symbol_id,
            price,
            quantity,
            maker_order_id: maker,
            taker_order_id: taker,
            maker_account,
            taker_account,
            maker_sub_account,
            taker_sub_account,
            maker_side,
        }
    }
}
