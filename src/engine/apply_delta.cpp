#include "engine/apply_delta.hpp"
#include "orderbook/orderbook.hpp"
#include <algorithm>

void applyDelta(const Delta& delta, OrderBook& book)
{
    // ------------------------------------------------------------------
    // Prepare Bid window.
    // Only qty > 0 can introduce a level that is not currently present, and
    // only if the depth filter will accept it: a far tick that updateBid()
    // drops anyway must not force a window rebuild.
    // Out-of-window deletions are ignored by updateLevel().
    // ------------------------------------------------------------------
    bool has_bid_insert = false;
    int64_t bid_lo = 0;
    int64_t bid_hi = 0;

    for (const auto& [tick, qty] : delta.bids) {
        if (qty == 0 || !book.acceptsBid(tick))
            continue;

        if (!has_bid_insert) {
            bid_lo = tick;
            bid_hi = tick;
            has_bid_insert = true;
        } else {
            bid_lo = std::min(bid_lo, tick);
            bid_hi = std::max(bid_hi, tick);
        }
    }

    if (has_bid_insert)
        book.prepareBidRange(bid_lo, bid_hi);

    // ------------------------------------------------------------------
    // Prepare Ask window.
    // ------------------------------------------------------------------
    bool has_ask_insert = false;
    int64_t ask_lo = 0;
    int64_t ask_hi = 0;

    for (const auto& [tick, qty] : delta.asks) {
        if (qty == 0 || !book.acceptsAsk(tick))
            continue;

        if (!has_ask_insert) {
            ask_lo = tick;
            ask_hi = tick;
            has_ask_insert = true;
        } else {
            ask_lo = std::min(ask_lo, tick);
            ask_hi = std::max(ask_hi, tick);
        }
    }

    if (has_ask_insert)
        book.prepareAskRange(ask_lo, ask_hi);

    // ------------------------------------------------------------------
    // Hot path.
    // Window preparation is already done, so updateLevel() only handles
    // the individual level mutation.
    // ------------------------------------------------------------------
    for (const auto& [tick, qty] : delta.bids)
        book.updateBid(tick, qty);

    for (const auto& [tick, qty] : delta.asks)
        book.updateAsk(tick, qty);
}