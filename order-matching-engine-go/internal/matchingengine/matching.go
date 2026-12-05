package matchingengine

// MatchOutcome mirrors the production engine's outcome classification.
type MatchOutcome uint8

const (
	// Accepted (any non-rejected order falls into one of these)
	MatchAcceptedFullyFilled MatchOutcome = 0 // quantity drove to 0 inside the sweep
	MatchAcceptedRested      MatchOutcome = 1 // LIMIT GTC with residual that landed on the book
	MatchAcceptedIocCanceled MatchOutcome = 2 // IOC (or Market) with residual that was dropped
	// Rejected (no rests, no further matching)
	MatchRejectedFokInsufficient   MatchOutcome = 10 // FOK pre-walk found we couldn't fully fill
	MatchRejectedMaxCost           MatchOutcome = 11 // Market BUY where the best ask cost > MaxCost
	MatchRejectedMarketNoLiquidity MatchOutcome = 12 // Market against an empty opposite side
	MatchRejectedInvalid           MatchOutcome = 13 // price/qty/MaxCost combo not allowed
	// STP outcome: aggressor cancelled at first same-account collision.
	// Prior fills against other accounts (if any) stand in `trades`.
	MatchAbortedStp MatchOutcome = 20
)

type StandardMatchingStrategy struct{}

func NewStandardMatchingStrategy() *StandardMatchingStrategy {
	return &StandardMatchingStrategy{}
}

// canFullyFill is the FOK pre-walk: true iff the full incoming quantity can
// be filled at crossing prices WITHOUT hitting a same-account resting order
// (because STP would abort there). Pure read of book state.
func canFullyFill(book *OrderBook, incoming *Order) bool {
	needed := incoming.Quantity
	if incoming.Side == Buy {
		if book.bestAsk == -1 {
			return false
		}
		p := book.bestAsk
		for int64(p) < int64(MaxPrice) && needed > 0 {
			if !book.askMask.Test(uint64(p)) {
				np := book.askMask.FindFirstSet(uint64(p))
				if np >= MaxPrice {
					return false
				}
				p = Price(np)
			}
			if p > incoming.Price {
				return false
			}
			level := &book.asks[p]
			slot := level.HeadSlot
			for slot >= 0 && needed > 0 {
				maker := &level.Orders[slot]
				if maker.AccountID == incoming.AccountID {
					// Aggressor would STP-abort here; can't fully fill.
					return false
				}
				if maker.Quantity >= needed {
					needed = 0
				} else {
					needed -= maker.Quantity
				}
				slot = maker.Next
			}
			p++
		}
	} else {
		if book.bestBid == 0 && !book.bidMask.Test(0) {
			return false
		}
		p := book.bestBid
		for p >= 0 && needed > 0 {
			if !book.bidMask.Test(uint64(p)) {
				if p == 0 {
					return false
				}
				np := book.bidMask.FindFirstSetDown(uint64(p - 1))
				if np >= MaxPrice {
					return false
				}
				p = Price(np)
			}
			if p < incoming.Price {
				return false
			}
			level := &book.bids[p]
			slot := level.HeadSlot
			for slot >= 0 && needed > 0 {
				maker := &level.Orders[slot]
				if maker.AccountID == incoming.AccountID {
					return false
				}
				if maker.Quantity >= needed {
					needed = 0
				} else {
					needed -= maker.Quantity
				}
				slot = maker.Next
			}
			if p == 0 {
				break
			}
			p--
		}
	}
	return needed == 0
}

// Match applies `incoming` against `book`, appending Trades. Mutates
// incoming.Quantity to the unfilled residual; the book is mutated (makers
// unlinked, GTC residual rested). Ported from the production engine: STP
// cancel-newest, TIF GTC/IOC/FOK, Market BUY MaxCost cap, and outcome
// classification, woven into the upstream bitset-skip sweep.
//
// Best bid/ask invariant: whenever the sweep loop is entered, the swept
// side's best price is re-derived from the price bitset on EVERY exit from
// the sweep — normal completion, STP abort and Market-BUY budget stop alike —
// so BestBid()/BestAsk() are exact after Match returns.
func (s *StandardMatchingStrategy) Match(book *OrderBook, incoming *Order, trades *[]Trade) MatchOutcome {
	// Input validation the wire layer should have done but the matcher
	// re-checks defensively (mirrors production).
	if incoming.Quantity == 0 {
		return MatchRejectedInvalid
	}
	if incoming.OrderType == Limit {
		if incoming.Price <= 0 || int64(incoming.Price) >= int64(MaxPrice) {
			return MatchRejectedInvalid
		}
		if incoming.MaxCost != 0 {
			// MaxCost is a Market-only field.
			return MatchRejectedInvalid
		}
	} else { // Market
		if incoming.Tif != IOC && incoming.Tif != GTC {
			// Market is implicitly IOC; reject FOK on Market explicitly.
			return MatchRejectedInvalid
		}
		if incoming.MaxCost < 0 {
			return MatchRejectedInvalid
		}
		if incoming.MaxCost > 0 && incoming.Side != Buy {
			// MaxCost is only supported on Market BUY.
			return MatchRejectedInvalid
		}
	}

	// FOK pre-walk.
	if incoming.Tif == FOK {
		if !canFullyFill(book, incoming) {
			return MatchRejectedFokInsufficient
		}
	}

	// Market price ceiling/floor — the sweep runs to here. The incoming
	// order's own price is left untouched.
	effectivePrice := incoming.Price
	if incoming.OrderType == Market {
		if incoming.Side == Buy {
			effectivePrice = Price(MaxPrice - 1)
		} else {
			effectivePrice = 0
		}
	}

	initialQty := incoming.Quantity
	var cumulativeCost int64 // Market BUY only
	abortedStp := false
	// Captured at entry for outcome classification: a market order against
	// an EMPTY opposing book is "no liquidity", not "MaxCost blocked".
	var opposingEmpty bool
	if incoming.Side == Buy {
		opposingEmpty = book.bestAsk == -1
	} else {
		opposingEmpty = book.bestBid == 0 && !book.bidMask.Test(0)
	}

	if incoming.Side == Buy {
		// BUY side: walk asks low → high.
		if book.bestAsk != -1 {
			// Sweep-entry best ask: no ask bit exists below it, so the
			// post-sweep re-derive can start here instead of scanning the
			// whole bitset (observably identical; large-domain perf).
			sweepStartAsk := book.bestAsk
			p := book.bestAsk
		buySweep:
			for int64(p) < int64(MaxPrice) {
				if !book.askMask.Test(uint64(p)) {
					np := book.askMask.FindFirstSet(uint64(p))
					if np >= MaxPrice {
						break
					}
					p = Price(np)
				}
				if p > effectivePrice {
					break
				}

				level := &book.asks[p]
				if level.ActiveCount > 0 {
					slot := level.HeadSlot
					for slot >= 0 {
						maker := &level.Orders[slot]
						nextSlot := maker.Next

						// STP cancel-newest: abort the aggressor at the first
						// same-account collision. Prior fills stand.
						if maker.AccountID == incoming.AccountID {
							abortedStp = true
							incoming.Quantity = 0 // suppress residual rest
							break buySweep
						}

						qty := incoming.Quantity
						if maker.Quantity < qty {
							qty = maker.Quantity
						}
						if incoming.OrderType == Market && incoming.MaxCost > 0 {
							remainingBudget := incoming.MaxCost - cumulativeCost
							if remainingBudget <= 0 {
								// Budget exhausted. Stop matching.
								break buySweep
							}
							affordableAtP := remainingBudget / int64(p)
							if affordableAtP == 0 {
								// Even one unit at this price overshoots.
								break buySweep
							}
							if affordableAtP < int64(qty) {
								qty = Quantity(affordableAtP)
							}
						}
						if qty == 0 {
							break buySweep
						}

						*trades = append(*trades, NewTrade(
							maker.ID, maker.AccountID,
							incoming.ID, incoming.AccountID,
							incoming.SymbolID, maker.Price, qty,
							Sell, // makerSide: this maker is an ask
							maker.SubAccountID, incoming.SubAccountID))
						cumulativeCost += int64(qty) * int64(maker.Price)
						maker.Quantity -= qty
						incoming.Quantity -= qty

						if maker.Quantity == 0 {
							filledID := maker.ID
							maker.Active = false
							level.HeadSlot = nextSlot
							if nextSlot >= 0 {
								level.Orders[nextSlot].Prev = -1
							} else {
								level.TailSlot = -1
							}
							maker.Next = level.FreeHead
							maker.Prev = -1
							level.FreeHead = slot
							level.ActiveCount--
							book.idToLocation.Erase(uint64(filledID))

							if level.ActiveCount == 0 {
								book.askMask.Clear(uint64(p))
								clearLevelStorage(level)
								break // out of level-walk; continue outer at p+1
							}
						}
						if incoming.Quantity == 0 {
							break
						}
						slot = nextSlot
					}
				}
				if incoming.Quantity == 0 {
					break
				}
				p++
			}
			// Re-derive bestAsk after the sweep: lowest still-set bit, starting
			// at the sweep-entry best. Runs on every exit from the sweep —
			// including the STP-abort and budget-stop breaks above — because
			// fills made before the break may already have emptied the
			// entry-best level.
			np := book.askMask.FindFirstSet(uint64(sweepStartAsk))
			if np >= MaxPrice {
				book.bestAsk = -1
			} else {
				book.bestAsk = Price(np)
			}
		}
	} else {
		// SELL side: walk bids high → low.
		if !(book.bestBid == 0 && !book.bidMask.Test(0)) {
			// Mirror of sweepStartAsk: no bid bit exists above it.
			sweepStartBid := book.bestBid
			p := book.bestBid
		sellSweep:
			for p >= 0 {
				if !book.bidMask.Test(uint64(p)) {
					if p == 0 {
						break
					}
					np := book.bidMask.FindFirstSetDown(uint64(p - 1))
					if np >= MaxPrice {
						if book.bidMask.Test(0) {
							p = 0
						} else {
							break
						}
					} else {
						p = Price(np)
					}
					if !book.bidMask.Test(uint64(p)) {
						break
					}
				}
				if p < effectivePrice {
					break
				}

				level := &book.bids[p]
				if level.ActiveCount > 0 {
					slot := level.HeadSlot
					for slot >= 0 {
						maker := &level.Orders[slot]
						nextSlot := maker.Next

						if maker.AccountID == incoming.AccountID {
							abortedStp = true
							incoming.Quantity = 0
							break sellSweep
						}

						qty := incoming.Quantity
						if maker.Quantity < qty {
							qty = maker.Quantity
						}
						if qty == 0 {
							break sellSweep
						}

						*trades = append(*trades, NewTrade(
							maker.ID, maker.AccountID,
							incoming.ID, incoming.AccountID,
							incoming.SymbolID, maker.Price, qty,
							Buy, // makerSide: this maker is a bid
							maker.SubAccountID, incoming.SubAccountID))
						maker.Quantity -= qty
						incoming.Quantity -= qty

						if maker.Quantity == 0 {
							filledID := maker.ID
							maker.Active = false
							level.HeadSlot = nextSlot
							if nextSlot >= 0 {
								level.Orders[nextSlot].Prev = -1
							} else {
								level.TailSlot = -1
							}
							maker.Next = level.FreeHead
							maker.Prev = -1
							level.FreeHead = slot
							level.ActiveCount--
							book.idToLocation.Erase(uint64(filledID))

							if level.ActiveCount == 0 {
								book.bidMask.Clear(uint64(p))
								clearLevelStorage(level)
								break
							}
						}
						if incoming.Quantity == 0 {
							break
						}
						slot = nextSlot
					}
				}
				if incoming.Quantity == 0 {
					break
				}
				if p == 0 {
					break
				}
				p--
			}
			// Re-derive bestBid after the sweep, starting at the sweep-entry
			// best. Runs on every exit from the sweep, including the
			// STP-abort break above (mirror of the bestAsk re-derive).
			np := book.bidMask.FindFirstSetDown(uint64(sweepStartBid))
			if np >= MaxPrice {
				book.bestBid = 0
			} else {
				book.bestBid = Price(np)
			}
		}
	}

	// Classify the outcome + handle the residual.
	if abortedStp {
		return MatchAbortedStp
	}

	filled := initialQty - incoming.Quantity

	if incoming.Quantity == 0 {
		return MatchAcceptedFullyFilled
	}

	// Residual present.
	if incoming.OrderType == Market {
		// Market with residual = budget exhausted or no liquidity. An EMPTY
		// opposing book is no-liquidity regardless of MaxCost.
		if filled == 0 && opposingEmpty {
			return MatchRejectedMarketNoLiquidity
		}
		if incoming.MaxCost > 0 && filled == 0 {
			return MatchRejectedMaxCost
		}
		if filled == 0 {
			return MatchRejectedMarketNoLiquidity
		}
		// Partial fill (Market is implicitly IOC).
		return MatchAcceptedIocCanceled
	}

	// Limit with residual.
	if incoming.Tif == IOC {
		return MatchAcceptedIocCanceled
	}
	// GTC (default): rest the residual.
	// FOK with residual is impossible — the pre-walk would have rejected.
	book.AddOrder(incoming)
	return MatchAcceptedRested
}
