//! Synchronous matching-semantics tests, ported from the production
//! engine's suites (order book / basic / TIF / STP / max_cost / property).
//! These drive OrderBook + StandardMatchingStrategy directly — no Exchange
//! threads — so every assertion is deterministic.

use std::collections::BTreeMap;

use matching_engine::{
    AccountId, CancelResult, MAX_PRICE, MatchOutcome, Order, OrderBook, OrderId, OrderSide,
    OrderType, Price, Quantity, StandardMatchingStrategy, TimeInForce, Trade,
};

const SYM: i32 = 1;

fn limit_buy(id: OrderId, acct: AccountId, p: Price, q: Quantity) -> Order {
    Order::new(id, acct, SYM, OrderSide::Buy, OrderType::Limit, p, q)
}
fn limit_sell(id: OrderId, acct: AccountId, p: Price, q: Quantity) -> Order {
    Order::new(id, acct, SYM, OrderSide::Sell, OrderType::Limit, p, q)
}
fn market_buy(id: OrderId, acct: AccountId, q: Quantity, max_cost: i64) -> Order {
    Order::new_with_tif(
        id,
        acct,
        SYM,
        OrderSide::Buy,
        OrderType::Market,
        0,
        q,
        TimeInForce::Ioc,
        max_cost,
    )
}
fn tif_ord(
    id: OrderId,
    acct: AccountId,
    side: OrderSide,
    p: Price,
    q: Quantity,
    tif: TimeInForce,
) -> Order {
    Order::new_with_tif(id, acct, SYM, side, OrderType::Limit, p, q, tif, 0)
}

fn setup() -> (OrderBook, StandardMatchingStrategy, Vec<Trade>) {
    (
        OrderBook::new(),
        StandardMatchingStrategy::new(),
        Vec::new(),
    )
}

// ─── OrderBook unit tests (add/cancel/iterate/reset, no matching) ──────

#[test]
fn book_construct_is_empty() {
    let b = OrderBook::new();
    assert_eq!(b.best_bid(), 0);
    assert_eq!(b.best_ask(), -1);
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn book_add_bid_updates_best_bid() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 5000, 10));
    assert_eq!(b.best_bid(), 5000);
    assert_eq!(b.best_ask(), -1);
    assert_eq!(b.active_order_count(), 1);
}

#[test]
fn book_add_ask_updates_best_ask() {
    let mut b = OrderBook::new();
    b.add_order(&limit_sell(1, 100, 5500, 7));
    assert_eq!(b.best_bid(), 0);
    assert_eq!(b.best_ask(), 5500);
    assert_eq!(b.active_order_count(), 1);
}

#[test]
fn book_multiple_bids_retain_best_at_highest_price() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 4900, 10));
    assert_eq!(b.best_bid(), 4900);
    b.add_order(&limit_buy(2, 100, 5100, 5));
    assert_eq!(b.best_bid(), 5100);
    b.add_order(&limit_buy(3, 100, 5000, 3));
    assert_eq!(b.best_bid(), 5100);
}

#[test]
fn book_multiple_asks_retain_best_at_lowest_price() {
    let mut b = OrderBook::new();
    b.add_order(&limit_sell(1, 100, 5500, 10));
    assert_eq!(b.best_ask(), 5500);
    b.add_order(&limit_sell(2, 100, 5300, 5));
    assert_eq!(b.best_ask(), 5300);
    b.add_order(&limit_sell(3, 100, 5400, 3));
    assert_eq!(b.best_ask(), 5300);
}

#[test]
fn book_rejects_invalid_price() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, -1, 10));
    b.add_order(&limit_buy(2, 100, MAX_PRICE as Price, 10));
    b.add_order(&limit_buy(3, 100, MAX_PRICE as Price + 5, 10));
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn book_rejects_zero_quantity() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 5000, 0));
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn book_rejects_zero_price_on_both_sides() {
    // Price 0 is reserved (it is the "no bid" sentinel of best_bid), so
    // add_order must refuse it exactly like the matcher does.
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 0, 10));
    b.add_order(&limit_sell(2, 100, 0, 10));
    assert_eq!(b.active_order_count(), 0);
    assert_eq!(b.best_bid(), 0);
    assert_eq!(b.best_ask(), -1, "no ask may rest at price 0");
    assert_eq!(b.level_quantity(OrderSide::Buy, 0), 0);
    assert_eq!(b.level_quantity(OrderSide::Sell, 0), 0);
    assert_eq!(b.cancel_order(100, 1), CancelResult::UnknownOrderId);
    assert_eq!(b.cancel_order(100, 2), CancelResult::UnknownOrderId);

    // The lowest valid price still works.
    b.add_order(&limit_sell(3, 100, 1, 10));
    assert_eq!(b.best_ask(), 1);
    assert_eq!(b.active_order_count(), 1);
}

#[test]
fn book_zero_price_ask_cannot_reach_the_max_cost_division() {
    // An ask resting at price 0 used to make a capped Market BUY divide
    // its remaining budget by 0. add_order now refuses the ask, so the
    // capped buy simply finds no liquidity.
    let (mut b, s, mut trades) = setup();
    b.add_order(&limit_sell(1, 100, 0, 10));

    let mut buy = market_buy(2, 200, 5, 1_000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::RejectedMarketNoLiquidity);
    assert!(trades.is_empty());
    assert_eq!(buy.quantity, 5);
}

#[test]
fn book_cancel_owned_order_returns_ok() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(42, 100, 5000, 10));
    assert_eq!(b.cancel_order(100, 42), CancelResult::Ok);
    assert_eq!(b.active_order_count(), 0);
    assert_eq!(b.best_bid(), 0, "best-bid reverts to 0 sentinel");
}

#[test]
fn book_cancel_unknown_order_rejects() {
    let mut b = OrderBook::new();
    assert_eq!(b.cancel_order(100, 99), CancelResult::UnknownOrderId);
}

#[test]
fn book_cancel_from_wrong_account_rejects() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(42, 100, 5000, 10));
    assert_eq!(b.cancel_order(999, 42), CancelResult::WrongAccount);
    assert_eq!(
        b.active_order_count(),
        1,
        "wrong-account cancel must not mutate"
    );
}

#[test]
fn book_cancel_last_ask_at_best_updates_best_ask() {
    let mut b = OrderBook::new();
    b.add_order(&limit_sell(1, 100, 5500, 5));
    b.add_order(&limit_sell(2, 100, 5700, 5));
    b.cancel_order(100, 1);
    assert_eq!(b.best_ask(), 5700);
}

#[test]
fn book_adds_at_same_level_maintain_fifo() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 5000, 1));
    b.add_order(&limit_buy(2, 200, 5000, 2));
    b.add_order(&limit_buy(3, 300, 5000, 3));

    let mut ids: Vec<OrderId> = Vec::new();
    b.for_each_active_order(|o, _| ids.push(o.id));
    assert_eq!(ids, vec![1, 2, 3]);
}

#[test]
fn book_reset_empties_everything() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 5000, 10));
    b.add_order(&limit_sell(2, 100, 5500, 10));
    assert_eq!(b.active_order_count(), 2);
    b.reset();
    assert_eq!(b.active_order_count(), 0);
    assert_eq!(b.best_bid(), 0);
    assert_eq!(b.best_ask(), -1);
    b.add_order(&limit_buy(3, 100, 5200, 5));
    assert_eq!(b.best_bid(), 5200);
}

#[test]
fn book_add_cancel_add_same_slot_reused() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 5000, 10));
    b.cancel_order(100, 1);
    b.add_order(&limit_buy(2, 100, 5000, 7));

    let mut active = 0;
    b.for_each_active_order(|_, _| active += 1);
    assert_eq!(active, 1);
    assert_eq!(b.active_order_count(), 1);
}

#[test]
fn book_for_each_active_order_spans_both_sides() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 5000, 1));
    b.add_order(&limit_sell(2, 200, 5500, 2));
    b.add_order(&limit_buy(3, 300, 4800, 3));

    let (mut bids, mut asks) = (0, 0);
    b.for_each_active_order(|_, s| {
        if s == OrderSide::Buy {
            bids += 1;
        } else {
            asks += 1;
        }
    });
    assert_eq!(bids, 2);
    assert_eq!(asks, 1);
}

#[test]
fn book_bids_are_visited_ascending_by_price() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 4500, 1));
    b.add_order(&limit_buy(2, 200, 4700, 1));
    b.add_order(&limit_buy(3, 300, 4600, 1));

    let mut seen: Vec<Price> = Vec::new();
    b.for_each_active_order(|o, s| {
        if s == OrderSide::Buy {
            seen.push(o.price);
        }
    });
    assert_eq!(seen.len(), 3);
    assert!(seen[0] < seen[1] && seen[1] < seen[2]);
}

#[test]
fn book_level_quantity_aggregates_active_orders() {
    let mut b = OrderBook::new();
    b.add_order(&limit_buy(1, 100, 5000, 4));
    b.add_order(&limit_buy(2, 200, 5000, 6));
    assert_eq!(b.level_quantity(OrderSide::Buy, 5000), 10);
    assert_eq!(b.level_quantity(OrderSide::Sell, 5000), 0);
    b.cancel_order(100, 1);
    assert_eq!(b.level_quantity(OrderSide::Buy, 5000), 6);
}

// ─── Basic matching (limit + market) ────────────────────────────────────

#[test]
fn match_no_cross_limit_order_rests_and_updates_bbo() {
    let (mut b, s, mut trades) = setup();
    let mut o = limit_buy(1, 100, 5000, 10);
    let out = s.r#match(&mut b, &mut o, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedRested);
    assert!(trades.is_empty());
    assert_eq!(b.best_bid(), 5000);
    assert_eq!(o.quantity, 10, "residual sits on the book");
    assert_eq!(b.active_order_count(), 1);
}

#[test]
fn match_crossing_limit_fully_fills_against_resting() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5500, 10), &mut trades);
    trades.clear();

    let mut buy = limit_buy(2, 200, 5500, 10);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 1);
    let t = trades[0];
    assert_eq!(t.symbol_id, SYM);
    assert_eq!(t.price, 5500);
    assert_eq!(t.quantity, 10);
    assert_eq!(t.maker_order_id, 1);
    assert_eq!(t.taker_order_id, 2);
    assert_eq!(t.maker_account, 100);
    assert_eq!(t.taker_account, 200);
    assert_eq!(t.maker_side, OrderSide::Sell);
    assert_eq!(b.best_ask(), -1, "ask side now empty");
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn match_partial_fill_rests_residual_when_gtc() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 3), &mut trades);
    trades.clear();

    let mut buy = limit_buy(2, 200, 5000, 10);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedRested);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 3);
    assert_eq!(buy.quantity, 7);
    assert_eq!(b.best_bid(), 5000);
    assert_eq!(b.active_order_count(), 1);
}

#[test]
fn match_sweep_multi_levels_in_price_time_order() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 2), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 100, 5100, 2), &mut trades);
    s.r#match(&mut b, &mut limit_sell(3, 100, 5200, 2), &mut trades);
    trades.clear();

    let mut buy = limit_buy(4, 200, 5200, 5);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 3);
    assert_eq!(trades[0].price, 5000);
    assert_eq!(trades[1].price, 5100);
    assert_eq!(trades[2].price, 5200);
    assert_eq!(trades[2].quantity, 1);
    assert_eq!(b.best_ask(), 5200, "remaining 1 at 5200");
}

#[test]
fn match_fifo_time_priority_within_same_level() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 3), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 200, 5000, 3), &mut trades);
    s.r#match(&mut b, &mut limit_sell(3, 300, 5000, 3), &mut trades);
    trades.clear();

    s.r#match(&mut b, &mut limit_buy(4, 999, 5000, 7), &mut trades);

    assert_eq!(trades.len(), 3);
    assert_eq!(trades[0].maker_order_id, 1);
    assert_eq!(trades[1].maker_order_id, 2);
    assert_eq!(trades[2].maker_order_id, 3);
    assert_eq!(trades[0].quantity, 3);
    assert_eq!(trades[1].quantity, 3);
    assert_eq!(trades[2].quantity, 1);
}

#[test]
fn match_market_buy_consumes_best_asks_to_zero_liquidity() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 3), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 100, 5300, 2), &mut trades);
    trades.clear();

    let mut buy = Order::new(3, 200, SYM, OrderSide::Buy, OrderType::Market, 0, 10);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedIocCanceled);
    assert_eq!(trades.len(), 2);
    assert_eq!(buy.quantity, 5, "residual 5 was not added to the book");
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn match_market_buy_on_empty_asks_reports_no_liquidity() {
    let (mut b, s, mut trades) = setup();
    let mut buy = Order::new(1, 200, SYM, OrderSide::Buy, OrderType::Market, 0, 5);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::RejectedMarketNoLiquidity);
    assert!(trades.is_empty());
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn match_market_sell_sweeps_bids_high_to_low() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_buy(1, 100, 4500, 2), &mut trades);
    s.r#match(&mut b, &mut limit_buy(2, 100, 4700, 2), &mut trades);
    s.r#match(&mut b, &mut limit_buy(3, 100, 4600, 2), &mut trades);
    trades.clear();

    let mut sell = Order::new(4, 200, SYM, OrderSide::Sell, OrderType::Market, 0, 5);
    let out = s.r#match(&mut b, &mut sell, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 3);
    assert_eq!(trades[0].price, 4700);
    assert_eq!(trades[1].price, 4600);
    assert_eq!(trades[2].price, 4500);
}

#[test]
fn match_rejects_invalid_limit_price() {
    let (mut b, s, mut trades) = setup();
    assert_eq!(
        s.r#match(&mut b, &mut limit_buy(1, 100, 0, 10), &mut trades),
        MatchOutcome::RejectedInvalid
    );
    assert_eq!(
        s.r#match(
            &mut b,
            &mut limit_buy(2, 100, MAX_PRICE as Price, 10),
            &mut trades
        ),
        MatchOutcome::RejectedInvalid
    );
}

#[test]
fn match_rejects_zero_quantity() {
    let (mut b, s, mut trades) = setup();
    assert_eq!(
        s.r#match(&mut b, &mut limit_buy(1, 100, 5000, 0), &mut trades),
        MatchOutcome::RejectedInvalid
    );
}

#[test]
fn match_rejects_fok_on_market_order() {
    let (mut b, s, mut trades) = setup();
    let mut o = Order::new_with_tif(
        1,
        100,
        SYM,
        OrderSide::Buy,
        OrderType::Market,
        0,
        5,
        TimeInForce::Fok,
        0,
    );
    assert_eq!(
        s.r#match(&mut b, &mut o, &mut trades),
        MatchOutcome::RejectedInvalid
    );
}

// ─── TIF (IOC + FOK) ────────────────────────────────────────────────────

#[test]
fn tif_ioc_fillable_in_full_acts_like_gtc_but_no_rest() {
    let (mut b, s, mut trades) = setup();
    s.r#match(
        &mut b,
        &mut tif_ord(1, 100, OrderSide::Sell, 5000, 10, TimeInForce::Gtc),
        &mut trades,
    );
    trades.clear();

    let mut ioc = tif_ord(2, 200, OrderSide::Buy, 5000, 10, TimeInForce::Ioc);
    let out = s.r#match(&mut b, &mut ioc, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 1);
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn tif_ioc_partially_fills_and_drops_residual() {
    let (mut b, s, mut trades) = setup();
    s.r#match(
        &mut b,
        &mut tif_ord(1, 100, OrderSide::Sell, 5000, 3, TimeInForce::Gtc),
        &mut trades,
    );
    trades.clear();

    let mut ioc = tif_ord(2, 200, OrderSide::Buy, 5000, 10, TimeInForce::Ioc);
    let out = s.r#match(&mut b, &mut ioc, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedIocCanceled);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 3);
    assert_eq!(ioc.quantity, 7);
    assert_eq!(b.best_bid(), 0, "IOC residual dropped — sentinel bestBid");
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn tif_ioc_against_empty_book_is_canceled() {
    let (mut b, s, mut trades) = setup();
    let mut ioc = tif_ord(1, 200, OrderSide::Buy, 5000, 10, TimeInForce::Ioc);
    let out = s.r#match(&mut b, &mut ioc, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedIocCanceled);
    assert!(trades.is_empty());
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn tif_fok_fills_atomically_or_rejects() {
    let (mut b, s, mut trades) = setup();
    s.r#match(
        &mut b,
        &mut tif_ord(1, 100, OrderSide::Sell, 5000, 3, TimeInForce::Gtc),
        &mut trades,
    );
    s.r#match(
        &mut b,
        &mut tif_ord(2, 100, OrderSide::Sell, 5100, 4, TimeInForce::Gtc),
        &mut trades,
    );
    trades.clear();

    // Total available at price ≤ 5100 = 7. FOK qty 7 should fill.
    let mut fok_ok = tif_ord(3, 200, OrderSide::Buy, 5100, 7, TimeInForce::Fok);
    let out_ok = s.r#match(&mut b, &mut fok_ok, &mut trades);
    assert_eq!(out_ok, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 2);

    b.reset();
    trades.clear();
    s.r#match(
        &mut b,
        &mut tif_ord(4, 100, OrderSide::Sell, 5000, 3, TimeInForce::Gtc),
        &mut trades,
    );
    trades.clear();

    // FOK qty 5 against available 3 — must reject atomically.
    let mut fok_bad = tif_ord(5, 200, OrderSide::Buy, 5000, 5, TimeInForce::Fok);
    let out_bad = s.r#match(&mut b, &mut fok_bad, &mut trades);

    assert_eq!(out_bad, MatchOutcome::RejectedFokInsufficient);
    assert!(trades.is_empty(), "no partial fills on FOK reject");
    assert_eq!(b.active_order_count(), 1, "resting maker untouched");
    assert_eq!(b.best_ask(), 5000);
}

#[test]
fn tif_fok_against_empty_book_rejects() {
    let (mut b, s, mut trades) = setup();
    let mut fok = tif_ord(1, 200, OrderSide::Buy, 5000, 1, TimeInForce::Fok);
    let out = s.r#match(&mut b, &mut fok, &mut trades);
    assert_eq!(out, MatchOutcome::RejectedFokInsufficient);
    assert!(trades.is_empty());
}

#[test]
fn tif_fok_rejects_when_stp_would_fire_before_filling_fully() {
    let (mut b, s, mut trades) = setup();
    // Account 999 sells 2; account 100 sells 5 (further down the FIFO).
    // FOK BUY from acct 100 wants 5 — would need to pass through the
    // acct-999 maker (2) then would STP-collide with its own maker (5).
    s.r#match(
        &mut b,
        &mut tif_ord(1, 999, OrderSide::Sell, 5000, 2, TimeInForce::Gtc),
        &mut trades,
    );
    s.r#match(
        &mut b,
        &mut tif_ord(2, 100, OrderSide::Sell, 5000, 5, TimeInForce::Gtc),
        &mut trades,
    );
    trades.clear();

    let mut fok = tif_ord(3, 100, OrderSide::Buy, 5000, 5, TimeInForce::Fok);
    let out = s.r#match(&mut b, &mut fok, &mut trades);

    assert_eq!(out, MatchOutcome::RejectedFokInsufficient);
    assert!(trades.is_empty());
    assert_eq!(b.active_order_count(), 2);
}

#[test]
fn tif_fok_multi_level_sweep_when_fully_fillable() {
    let (mut b, s, mut trades) = setup();
    s.r#match(
        &mut b,
        &mut tif_ord(1, 100, OrderSide::Sell, 5000, 2, TimeInForce::Gtc),
        &mut trades,
    );
    s.r#match(
        &mut b,
        &mut tif_ord(2, 100, OrderSide::Sell, 5100, 2, TimeInForce::Gtc),
        &mut trades,
    );
    s.r#match(
        &mut b,
        &mut tif_ord(3, 100, OrderSide::Sell, 5200, 2, TimeInForce::Gtc),
        &mut trades,
    );
    trades.clear();

    let mut fok = tif_ord(4, 200, OrderSide::Buy, 5200, 6, TimeInForce::Fok);
    let out = s.r#match(&mut b, &mut fok, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 3);
    assert_eq!(b.active_order_count(), 0);
}

// ─── STP (cancel-newest) ────────────────────────────────────────────────

#[test]
fn stp_same_account_self_cross_cancels_aggressor() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 10), &mut trades);
    trades.clear();

    let mut buy = limit_buy(2, 100, 5000, 10);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AbortedStp);
    assert!(trades.is_empty(), "no trade was recorded");
    assert_eq!(b.active_order_count(), 1, "maker untouched; aggressor gone");
    assert_eq!(b.best_ask(), 5000);
}

#[test]
fn stp_prior_fills_against_others_stand_before_stp_abort() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 999, 5000, 2), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 999, 5000, 3), &mut trades);
    s.r#match(&mut b, &mut limit_sell(3, 100, 5000, 5), &mut trades);
    trades.clear();

    let mut buy = limit_buy(4, 100, 5000, 20);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AbortedStp);
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].maker_order_id, 1);
    assert_eq!(trades[1].maker_order_id, 2);
    assert_eq!(trades[0].quantity, 2);
    assert_eq!(trades[1].quantity, 3);
    assert_eq!(b.active_order_count(), 1);
    assert_eq!(b.best_ask(), 5000);
}

#[test]
fn stp_does_not_fire_on_different_accounts() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 10), &mut trades);
    trades.clear();

    let mut buy = limit_buy(2, 200, 5000, 10);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 1);
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn stp_aborts_immediately_even_at_first_level() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 5), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 200, 5100, 5), &mut trades);
    trades.clear();

    // Account 100 buy at 5100 — hits own resting at 5000 first. STP
    // fires, NOTHING fills (no skipping past the collision).
    let mut buy = limit_buy(3, 100, 5100, 10);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AbortedStp);
    assert!(trades.is_empty());
    assert_eq!(b.active_order_count(), 2, "both makers untouched");
}

// ─── Market BUY max_cost cap ────────────────────────────────────────────

#[test]
fn max_cost_market_buy_fills_exactly_under_cap() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 5), &mut trades); // 5 @ 5000 = 25000
    s.r#match(&mut b, &mut limit_sell(2, 100, 5500, 5), &mut trades); // 5 @ 5500 = 27500
    trades.clear();

    // After 5 @ 5000 (=25000), budget 5000 left → 5000/5500 = 0 affordable.
    let mut buy = market_buy(3, 200, 10, 30000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedIocCanceled);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].price, 5000);
    assert_eq!(trades[0].quantity, 5);
    assert_eq!(buy.quantity, 5, "5 units couldn't fit under the cap");
}

#[test]
fn max_cost_market_buy_exceeding_cap_early_rejected() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 5), &mut trades);
    trades.clear();

    let mut buy = market_buy(2, 200, 5, 4000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::RejectedMaxCost);
    assert!(trades.is_empty());
    assert_eq!(b.active_order_count(), 1, "resting maker untouched");
}

#[test]
fn max_cost_market_buy_zero_cap_means_no_cap() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 3), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 100, 5500, 3), &mut trades);
    s.r#match(&mut b, &mut limit_sell(3, 100, 6000, 3), &mut trades);
    trades.clear();

    let mut buy = market_buy(4, 200, 9, 0);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedFullyFilled);
    assert_eq!(trades.len(), 3);
    assert_eq!(b.active_order_count(), 0);
}

#[test]
fn max_cost_market_buy_cap_aligns_exactly_on_level_boundary() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 4), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 100, 5500, 4), &mut trades);
    trades.clear();

    // max_cost = 20000 → exactly 4 @ 5000 fills; none affordable at 5500.
    let mut buy = market_buy(3, 200, 10, 20000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedIocCanceled);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 4);
    assert_eq!(buy.quantity, 6);
}

#[test]
fn max_cost_on_limit_order_rejected() {
    let (mut b, s, mut trades) = setup();
    let mut o = Order::new_with_tif(
        1,
        100,
        SYM,
        OrderSide::Buy,
        OrderType::Limit,
        5000,
        10,
        TimeInForce::Gtc,
        50000,
    );
    assert_eq!(
        s.r#match(&mut b, &mut o, &mut trades),
        MatchOutcome::RejectedInvalid
    );
}

#[test]
fn max_cost_on_market_sell_rejected() {
    let (mut b, s, mut trades) = setup();
    let mut o = Order::new_with_tif(
        1,
        100,
        SYM,
        OrderSide::Sell,
        OrderType::Market,
        0,
        10,
        TimeInForce::Ioc,
        50000,
    );
    assert_eq!(
        s.r#match(&mut b, &mut o, &mut trades),
        MatchOutcome::RejectedInvalid
    );
}

#[test]
fn max_cost_caps_average_price_properly() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 4900, 100), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 100, 5050, 100), &mut trades);
    s.r#match(&mut b, &mut limit_sell(3, 100, 5200, 100), &mut trades);
    trades.clear();

    let max_cost: i64 = 200000;
    let mut buy = market_buy(4, 200, 100, max_cost);
    s.r#match(&mut b, &mut buy, &mut trades);

    let spent: i64 = trades.iter().map(|t| (t.price) * (t.quantity as i64)).sum();
    assert!(spent <= max_cost, "spent {spent} > cap {max_cost}");
}

#[test]
fn max_cost_market_buy_with_cap_on_empty_book_reports_no_liquidity() {
    let (mut b, s, mut trades) = setup();
    let mut buy = market_buy(1, 200, 5, 1_000_000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::RejectedMarketNoLiquidity);
    assert!(trades.is_empty());
}

#[test]
fn max_cost_market_buy_budget_blocked_with_liquidity_still_max_cost() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 5), &mut trades);
    trades.clear();

    let mut buy = market_buy(2, 200, 5, 4000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::RejectedMaxCost);
    assert!(trades.is_empty());
}

// ─── Best bid/ask after an early exit from the sweep ────────────────────
//
// An STP abort or a max_cost stop can fire after the sweep has already
// emptied one or more levels. best_bid/best_ask must still be re-derived.

#[test]
fn bbo_stp_abort_after_emptying_best_ask_level_rederives_best_ask() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 999, 5000, 2), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 100, 5100, 5), &mut trades);
    trades.clear();

    // Account 100 takes the 2 @ 5000 (emptying that level), then collides
    // with its own ask at 5100.
    let mut buy = limit_buy(3, 100, 5100, 10);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AbortedStp);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].price, 5000);
    assert_eq!(trades[0].quantity, 2);
    assert_eq!(b.best_ask(), 5100, "best ask must be the true best");
    assert_eq!(b.level_quantity(OrderSide::Sell, 5000), 0);
    assert_eq!(b.level_quantity(OrderSide::Sell, b.best_ask()), 5);
    assert_eq!(b.best_bid(), 0, "aborted aggressor never rests");
    assert_eq!(b.active_order_count(), 1);

    // Cancel the last ask: the side is empty and must say so.
    assert_eq!(b.cancel_order(100, 2), CancelResult::Ok);
    assert_eq!(b.best_ask(), -1);
    assert_eq!(b.active_order_count(), 0);

    // A capped Market BUY against the now-empty side is "no liquidity",
    // not "budget blocked".
    trades.clear();
    let mut capped = market_buy(4, 200, 5, 1_000_000);
    let out = s.r#match(&mut b, &mut capped, &mut trades);
    assert_eq!(out, MatchOutcome::RejectedMarketNoLiquidity);
    assert!(trades.is_empty());
}

#[test]
fn bbo_stp_abort_after_emptying_best_bid_level_rederives_best_bid() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_buy(1, 999, 5100, 2), &mut trades);
    s.r#match(&mut b, &mut limit_buy(2, 100, 5000, 5), &mut trades);
    trades.clear();

    // Account 100 hits the 2 @ 5100 (emptying that level), then collides
    // with its own bid at 5000.
    let mut sell = limit_sell(3, 100, 5000, 10);
    let out = s.r#match(&mut b, &mut sell, &mut trades);

    assert_eq!(out, MatchOutcome::AbortedStp);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].price, 5100);
    assert_eq!(trades[0].quantity, 2);
    assert_eq!(b.best_bid(), 5000, "best bid must be the true best");
    assert_eq!(b.level_quantity(OrderSide::Buy, 5100), 0);
    assert_eq!(b.level_quantity(OrderSide::Buy, b.best_bid()), 5);
    assert_eq!(b.best_ask(), -1, "aborted aggressor never rests");
    assert_eq!(b.active_order_count(), 1);

    // Cancel the last bid: back to the 0 sentinel.
    assert_eq!(b.cancel_order(100, 2), CancelResult::Ok);
    assert_eq!(b.best_bid(), 0);
    assert_eq!(b.active_order_count(), 0);

    trades.clear();
    let mut sell = Order::new(4, 200, SYM, OrderSide::Sell, OrderType::Market, 0, 5);
    let out = s.r#match(&mut b, &mut sell, &mut trades);
    assert_eq!(out, MatchOutcome::RejectedMarketNoLiquidity);
    assert!(trades.is_empty());
}

#[test]
fn bbo_max_cost_stop_after_emptying_best_ask_level_rederives_best_ask() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 5), &mut trades); // 25000
    s.r#match(&mut b, &mut limit_sell(2, 100, 5500, 5), &mut trades);
    trades.clear();

    // 30000 buys all 5 @ 5000 (emptying the level); the 5000 left cannot
    // afford a single unit at 5500, so the sweep stops there.
    let mut buy = market_buy(3, 200, 10, 30000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedIocCanceled);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 5);
    assert_eq!(buy.quantity, 5);
    assert_eq!(b.best_ask(), 5500, "best ask must be the true best");
    assert_eq!(b.level_quantity(OrderSide::Sell, 5000), 0);
    assert_eq!(b.level_quantity(OrderSide::Sell, b.best_ask()), 5);
    assert_eq!(b.active_order_count(), 1);

    // Cancel the last ask, then a capped Market BUY finds an empty side.
    assert_eq!(b.cancel_order(100, 2), CancelResult::Ok);
    assert_eq!(b.best_ask(), -1);

    trades.clear();
    let mut capped = market_buy(4, 200, 5, 1_000_000);
    let out = s.r#match(&mut b, &mut capped, &mut trades);
    assert_eq!(out, MatchOutcome::RejectedMarketNoLiquidity);
    assert!(trades.is_empty());
}

#[test]
fn bbo_max_cost_stop_with_budget_exhausted_exactly_rederives_best_ask() {
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 4), &mut trades); // 20000
    s.r#match(&mut b, &mut limit_sell(2, 100, 5500, 4), &mut trades);
    trades.clear();

    // The budget is spent to the last unit on the 5000 level: the sweep
    // stops on "remaining budget <= 0" at the next level.
    let mut buy = market_buy(3, 200, 10, 20000);
    let out = s.r#match(&mut b, &mut buy, &mut trades);

    assert_eq!(out, MatchOutcome::AcceptedIocCanceled);
    assert_eq!(trades.len(), 1);
    assert_eq!(b.best_ask(), 5500);
    assert_eq!(b.active_order_count(), 1);
}

#[test]
fn bbo_stp_abort_at_first_maker_leaves_best_untouched() {
    // Nothing was consumed before the collision: best stays where it was.
    let (mut b, s, mut trades) = setup();
    s.r#match(&mut b, &mut limit_sell(1, 100, 5000, 5), &mut trades);
    s.r#match(&mut b, &mut limit_sell(2, 200, 5100, 5), &mut trades);
    s.r#match(&mut b, &mut limit_buy(3, 300, 4900, 5), &mut trades);
    trades.clear();

    let mut buy = limit_buy(4, 100, 5100, 10);
    assert_eq!(
        s.r#match(&mut b, &mut buy, &mut trades),
        MatchOutcome::AbortedStp
    );
    assert!(trades.is_empty());
    assert_eq!(b.best_ask(), 5000);
    assert_eq!(b.best_bid(), 4900);
    assert_eq!(b.active_order_count(), 3);
}

// ─── Property tests: random flow preserves FIFO, STP, and no-cross ──────

/// SplitMix64 — deterministic RNG with no external crates.
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }
    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    fn range(&mut self, low: u64, high: u64) -> u64 {
        low + self.next() % (high - low + 1)
    }
}

#[test]
fn property_random_flow_preserves_fifo_and_stp_and_cross() {
    for seed in [0xC0FFEEu64, 0xDEADBEEF, 0xCAFEBABE] {
        run_property_flow(seed);
    }
}

fn run_property_flow(seed: u64) {
    const N_ACCOUNTS: u64 = 8;
    const N_ITERS: usize = 10_000;
    const P_LO: u64 = 4000;
    const P_HI: u64 = 6000;

    let mut rng = SplitMix64::new(seed);
    let (mut b, s, _) = setup();

    let mut per_price_bids: BTreeMap<Price, Vec<OrderId>> = BTreeMap::new();
    let mut per_price_asks: BTreeMap<Price, Vec<OrderId>> = BTreeMap::new();
    struct ResterMeta {
        acct: AccountId,
        side: OrderSide,
        price: Price,
    }
    let mut rester: BTreeMap<OrderId, ResterMeta> = BTreeMap::new();

    let mut next_id: OrderId = 1;
    let (mut n_rest, mut n_cancel, mut n_ioc, mut n_cross, mut n_stp) = (0, 0, 0, 0, 0);

    for i in 0..N_ITERS {
        let mut trades: Vec<Trade> = Vec::new();
        let r = rng.range(0, 99);

        if r < 70 || rester.is_empty() {
            let side = if rng.range(0, 1) == 0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let mut o = Order::new(
                next_id,
                rng.range(1, N_ACCOUNTS),
                SYM,
                side,
                OrderType::Limit,
                rng.range(P_LO, P_HI) as Price,
                rng.range(1, 5) as Quantity,
            );
            next_id += 1;
            let out = s.r#match(&mut b, &mut o, &mut trades);
            match out {
                MatchOutcome::AcceptedRested => {
                    rester.insert(
                        o.id,
                        ResterMeta {
                            acct: o.account_id,
                            side: o.side,
                            price: o.price,
                        },
                    );
                    let q = if o.side == OrderSide::Buy {
                        &mut per_price_bids
                    } else {
                        &mut per_price_asks
                    };
                    q.entry(o.price).or_default().push(o.id);
                    n_rest += 1;
                }
                MatchOutcome::AcceptedFullyFilled => n_cross += 1,
                MatchOutcome::AbortedStp => n_stp += 1,
                _ => {}
            }
        } else if r < 85 {
            // Cancel a random outstanding rester.
            let idx = rng.range(0, rester.len() as u64 - 1) as usize;
            let id = *rester.keys().nth(idx).unwrap();
            let (acct, side, price) = {
                let m = &rester[&id];
                (m.acct, m.side, m.price)
            };
            if b.cancel_order(acct, id) == CancelResult::Ok {
                let q = if side == OrderSide::Buy {
                    &mut per_price_bids
                } else {
                    &mut per_price_asks
                };
                if let Some(v) = q.get_mut(&price)
                    && let Some(pos) = v.iter().position(|&x| x == id)
                {
                    v.remove(pos);
                }
                rester.remove(&id);
                n_cancel += 1;
            }
        } else {
            let side = if rng.range(0, 1) == 0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let mut ioc = Order::new_with_tif(
                next_id,
                rng.range(1, N_ACCOUNTS),
                SYM,
                side,
                OrderType::Limit,
                rng.range(P_LO, P_HI) as Price,
                rng.range(1, 5) as Quantity,
                TimeInForce::Ioc,
                0,
            );
            next_id += 1;
            s.r#match(&mut b, &mut ioc, &mut trades);
            n_ioc += 1;
        }

        for t in &trades {
            // (P3) STP: no self-trade ever.
            assert_ne!(t.maker_account, t.taker_account, "iter {i}: self-trade");
            // (P1) FIFO: matched maker must be the arrival-queue head.
            let q = if t.maker_side == OrderSide::Buy {
                &mut per_price_bids
            } else {
                &mut per_price_asks
            };
            let v = q.entry(t.price).or_default();
            assert!(
                !v.is_empty(),
                "iter {i}: trade at {} but queue empty",
                t.price
            );
            assert_eq!(
                v[0], t.maker_order_id,
                "iter {i}: FIFO head {} != maker {}",
                v[0], t.maker_order_id
            );
            // Pop the maker if it fully filled (left the book).
            let mut still_active = false;
            b.for_each_active_order(|o, _| {
                if o.id == t.maker_order_id {
                    still_active = true;
                }
            });
            if !still_active {
                v.remove(0);
                rester.remove(&t.maker_order_id);
            }
        }

        // (P4) bestBid < bestAsk whenever both sides populated.
        if b.best_bid() > 0 && b.best_ask() != -1 {
            assert!(
                b.best_bid() < b.best_ask(),
                "iter {i}: crossed book {} >= {}",
                b.best_bid(),
                b.best_ask()
            );
        }

        // (P5) bestBid / bestAsk are the true best of the arrival-queue
        // model after EVERY operation, including STP-aborted sweeps.
        let model_best_bid = per_price_bids
            .iter()
            .rev()
            .find(|(_, q)| !q.is_empty())
            .map_or(0, |(p, _)| *p);
        let model_best_ask = per_price_asks
            .iter()
            .find(|(_, q)| !q.is_empty())
            .map_or(-1, |(p, _)| *p);
        assert_eq!(b.best_bid(), model_best_bid, "iter {i}: stale best bid");
        assert_eq!(b.best_ask(), model_best_ask, "iter {i}: stale best ask");
    }

    assert!(n_rest > 0 && n_cancel > 0 && n_ioc > 0 && n_cross > 0 && n_stp > 0);
}
