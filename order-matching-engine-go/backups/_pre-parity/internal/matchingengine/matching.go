package matchingengine

type StandardMatchingStrategy struct{}

func NewStandardMatchingStrategy() *StandardMatchingStrategy {
	return &StandardMatchingStrategy{}
}

func (s *StandardMatchingStrategy) Match(book *OrderBook, incoming *Order, trades *[]Trade) {
	if incoming.OrderType == Market {
		if incoming.Side == Buy {
			incoming.Price = Price(MaxPrice)
		} else {
			incoming.Price = 0
		}
	}

	if incoming.Side == Buy {
		if book.bestAsk == -1 {
			if incoming.Quantity > 0 && incoming.OrderType != Market {
				book.AddOrder(incoming)
			}
			return
		}

		p := book.bestAsk
		for int64(p) < int64(MaxPrice) {
			if !book.askMask.Test(uint64(p)) {
				next := book.askMask.FindFirstSet(uint64(p))
				if next >= MaxPrice {
					break
				}
				p = Price(next)
			}

			if p > incoming.Price && incoming.OrderType == Limit {
				break
			}

			level := &book.asks[p]
			if level.ActiveCount > 0 {
				slot := level.HeadSlot
				for slot >= 0 {
					nextSlot := level.Orders[slot].Next
					bookID := level.Orders[slot].ID
					bookPrice := level.Orders[slot].Price
					bookQty := level.Orders[slot].Quantity

					qty := incoming.Quantity
					if bookQty < qty {
						qty = bookQty
					}
					*trades = append(*trades, NewTrade(bookID, incoming.ID, incoming.SymbolID, bookPrice, qty))

					level.Orders[slot].Quantity -= qty
					incoming.Quantity -= qty

					if level.Orders[slot].Quantity == 0 {
						// Unlink head, push to free list, erase id index entry.
						filledID := bookID
						level.Orders[slot].Active = false
						level.HeadSlot = nextSlot
						if nextSlot >= 0 {
							level.Orders[nextSlot].Prev = -1
						} else {
							level.TailSlot = -1
						}
						level.Orders[slot].Next = level.FreeHead
						level.Orders[slot].Prev = -1
						level.FreeHead = slot
						level.ActiveCount--
						book.idToLocation.Erase(uint64(filledID))

						if level.ActiveCount == 0 {
							book.askMask.Clear(uint64(p))
							level.Orders = level.Orders[:0]
							level.HeadSlot = -1
							level.TailSlot = -1
							level.FreeHead = -1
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
			p++
			if p > book.bestAsk {
				if int64(p) < int64(MaxPrice) {
					book.bestAsk = p
				} else {
					book.bestAsk = -1
				}
			}
		}
		if book.bestAsk >= 0 {
			next := book.askMask.FindFirstSet(uint64(book.bestAsk))
			if next >= MaxPrice {
				book.bestAsk = -1
			}
		}
	} else {
		// Sell side
		if book.bestBid == 0 && !book.bidMask.Test(0) {
			if incoming.Quantity > 0 && incoming.OrderType != Market {
				book.AddOrder(incoming)
			}
			return
		}

		p := book.bestBid
		for {
			if p < 0 {
				break
			}
			if !book.bidMask.Test(uint64(p)) {
				if p == 0 {
					break
				}
				next := book.bidMask.FindFirstSetDown(uint64(p - 1))
				if next >= MaxPrice {
					if book.bidMask.Test(0) {
						p = 0
					} else {
						break
					}
				} else {
					p = Price(next)
				}
				if !book.bidMask.Test(uint64(p)) {
					break
				}
			}

			if p < incoming.Price && incoming.OrderType == Limit {
				break
			}

			level := &book.bids[p]
			if level.ActiveCount > 0 {
				slot := level.HeadSlot
				for slot >= 0 {
					nextSlot := level.Orders[slot].Next
					bookID := level.Orders[slot].ID
					bookPrice := level.Orders[slot].Price
					bookQty := level.Orders[slot].Quantity

					qty := incoming.Quantity
					if bookQty < qty {
						qty = bookQty
					}
					*trades = append(*trades, NewTrade(bookID, incoming.ID, incoming.SymbolID, bookPrice, qty))

					level.Orders[slot].Quantity -= qty
					incoming.Quantity -= qty

					if level.Orders[slot].Quantity == 0 {
						filledID := bookID
						level.Orders[slot].Active = false
						level.HeadSlot = nextSlot
						if nextSlot >= 0 {
							level.Orders[nextSlot].Prev = -1
						} else {
							level.TailSlot = -1
						}
						level.Orders[slot].Next = level.FreeHead
						level.Orders[slot].Prev = -1
						level.FreeHead = slot
						level.ActiveCount--
						book.idToLocation.Erase(uint64(filledID))

						if level.ActiveCount == 0 {
							book.bidMask.Clear(uint64(p))
							level.Orders = level.Orders[:0]
							level.HeadSlot = -1
							level.TailSlot = -1
							level.FreeHead = -1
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
			book.bestBid = p
		}
		if book.bestBid > 0 && !book.bidMask.Test(uint64(book.bestBid)) {
			next := book.bidMask.FindFirstSetDown(uint64(book.bestBid))
			if next >= MaxPrice {
				book.bestBid = 0
			} else {
				book.bestBid = Price(next)
			}
			if !book.bidMask.Test(uint64(book.bestBid)) {
				book.bestBid = 0
			}
		}
	}

	if incoming.Quantity > 0 && incoming.OrderType != Market {
		book.AddOrder(incoming)
	}
}
