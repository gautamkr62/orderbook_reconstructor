#include "orderbook/orderbook.hpp"
#include<orderbook/side_book.hpp>
#include<algorithm> 
// ---------------------------------------------------------------------
// 
// ---------------------------------------------------------------------

OrderBook::OrderBook(int64_t best_bid_tick, int64_t best_ask_tick, size_t window_size, std::string label)
    : label_(std::move(label)) {
    int64_t mid_tick = (best_bid_tick + best_ask_tick) / 2;
    bids.init(mid_tick, window_size);
    asks.init(mid_tick, window_size);
}



// ---------------------------------------------------------------------
// applySnapshot
// ---------------------------------------------------------------------

// In orderbook.cpp — replace the existing applySnapshot implementation with this.

void OrderBook::applySnapshot(const std::vector<std::pair<int64_t, uint64_t>>& bids_data,
                              const std::vector<std::pair<int64_t, uint64_t>>& asks_data)
{
    // std::cout << "[SNAPSHOT] Applying " << bids_data.size()
    //           << " bids, " << asks_data.size() << " asks" << std::endl;

    // Each SideBook sees only its own side's ticks.
    // applySnapshot sizes the window from actual data — zero recenters.
    // Each window also covers the band the depth filter accepts around the
    // best price ([best bid x 0.5, best ask x 1.5] at MAX_DEPTH_RATIO = 0.5),
    // so no in-band update forces a recenter later.
    int64_t bid_band_lo = -1;
    if (!bids_data.empty()) {
        int64_t best_bid = bids_data.front().first;
        for (const auto& [tick, qty] : bids_data) best_bid = std::max(best_bid, tick);
        bid_band_lo = best_bid - static_cast<int64_t>(static_cast<double>(best_bid) * MAX_DEPTH_RATIO);
    }
    int64_t ask_band_hi = -1;
    if (!asks_data.empty()) {
        int64_t best_ask = asks_data.front().first;
        for (const auto& [tick, qty] : asks_data) best_ask = std::min(best_ask, tick);
        ask_band_hi = best_ask + static_cast<int64_t>(static_cast<double>(best_ask) * MAX_DEPTH_RATIO);
    }
    bids.applySnapshot(bids_data.data(), bids_data.size(), bid_band_lo, -1);
    asks.applySnapshot(asks_data.data(), asks_data.size(), -1, ask_band_hi);

    // recalcBest is called inside applySnapshot — no extra call needed here.
}

// ---------------------------------------------------------------------
// Delta Updates (Simple forwarding)
// ---------------------------------------------------------------------

void OrderBook::updateBid(int64_t tick, uint64_t qty) {
    // The depth filter applies to NEW levels only: an existing level (e.g. a
    // deep one from the snapshot) must keep receiving its updates, or its
    // quantity freezes at the snapshot value.
    if (qty > 0 && !acceptsBid(tick) && !bids.hasLevel(tick))
        return;  // new level further than MAX_DEPTH_RATIO from the best bid
    bids.updateLevel(tick, qty);
}

void OrderBook::updateAsk(int64_t tick, uint64_t qty) {
    // std::cout << "[Ask] tick=" << abs_tick
        // << " qty=" << quantity << '\n';

    if (qty > 0 && !acceptsAsk(tick) && !asks.hasLevel(tick))
        return;  // new level further than MAX_DEPTH_RATIO from the best ask
    asks.updateLevel(tick, qty);
}



// ---------------------------------------------------------------------
// Read API
// ---------------------------------------------------------------------

int64_t OrderBook::bestBid() const {
    std::shared_lock lock(mutex_);
    return bids.bestAbsTick();
}

int64_t OrderBook::bestAsk() const {
    std::shared_lock lock(mutex_);
    return asks.bestAbsTick();
}

void OrderBook::reset(int64_t best_bid_tick, int64_t best_ask_tick, size_t window_size) {
    int64_t mid_tick = (best_bid_tick + best_ask_tick) / 2;
    bids.init(mid_tick, window_size);
    asks.init(mid_tick, window_size);
}



OrderBook::ActiveSnapshot OrderBook::snapshotActiveLevels() const {
    std::shared_lock lock(mutex_);
    return snapshotActiveLevelsLocked();
}

// std::shared_mutex is not recursive: callers that already hold mutex_ (e.g.
// Validator::freeze) must use this, or libc++ deadlocks behind a waiting writer.
OrderBook::ActiveSnapshot OrderBook::snapshotActiveLevelsLocked() const {
    ActiveSnapshot snap;
    snap.bids.reserve(8192);
    snap.asks.reserve(8192);
    snapshotActiveLevelsInto(snap);
    return snap;
}

// Refill `snap` with every active level (bids best-first, asks best-first).
// Clears and reuses the caller's vectors, so a caller that keeps the same
// ActiveSnapshot across calls allocates only when the book grows.
void OrderBook::snapshotActiveLevelsInto(ActiveSnapshot& snap) const {
    snap.bids.clear();
    snap.asks.clear();

    // The summary bitmap has one bit per non-empty bitmap word, so both loops
    // visit only words that hold active levels: cost ~ active levels, not
    // window size (a 20M-slot BTC window is 312K bitmap words per side).

    // ---- BIDS: best bid first (descending price) ----
    const auto& bw = bids.getWindow();
    for (size_t sw = bw.summary.size(); sw-- > 0;) {
        uint64_t sword = bw.summary[sw];
        while (sword) {
            const int sbit = 63 - __builtin_clzll(sword);
            sword &= ~(1ULL << sbit);
            const size_t w = (sw << 6) + static_cast<size_t>(sbit);
            if (w >= bw.bitmap.size()) continue;
            uint64_t word = bw.bitmap[w];
            while (word) {
                const int bit = 63 - __builtin_clzll(word);
                word &= ~(1ULL << bit);
                const size_t idx = (w << 6) + static_cast<size_t>(bit);
                if (idx < bw.levels.size())
                    snap.bids.emplace_back(bw.base_tick + static_cast<int64_t>(idx), bw.levels[idx].quantity);
            }
        }
    }

    // ---- ASKS: best ask first (ascending price) ----
    const auto& aw = asks.getWindow();
    for (size_t sw = 0; sw < aw.summary.size(); ++sw) {
        uint64_t sword = aw.summary[sw];
        while (sword) {
            const int sbit = __builtin_ctzll(sword);
            sword &= sword - 1;
            const size_t w = (sw << 6) + static_cast<size_t>(sbit);
            if (w >= aw.bitmap.size()) continue;
            uint64_t word = aw.bitmap[w];
            while (word) {
                const int bit = __builtin_ctzll(word);
                word &= word - 1;
                const size_t idx = (w << 6) + static_cast<size_t>(bit);
                if (idx < aw.levels.size())
                    snap.asks.emplace_back(aw.base_tick + static_cast<int64_t>(idx), aw.levels[idx].quantity);
            }
        }
    }

}


bool OrderBook::verifyConsistency() const {
    std::shared_lock lock(mutex_);
    return verifyConsistencyLocked();
}

bool OrderBook::verifyConsistencyLocked() const {
    bool ok = true;
    if (!bids.verifyConsistency()) ok = false;
    if (!asks.verifyConsistency()) ok = false;
    return ok;
}

