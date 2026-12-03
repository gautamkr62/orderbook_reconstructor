#pragma once


#include <shared_mutex>
#include "orderbook/side_book.hpp"
#include<string> 
/**
 * OrderBook
 *
 * Aggregates BidSide and AskSide for a single trading symbol.
 * Uses a tick-indexed vector + bitmap layout for O(1) updates.
 *
 * ============================================================================
 * THREADING MODEL
 * ============================================================================
 * This class is NOT internally thread-safe.
 *
 * Single-Writer: Only the Reconciliation Engine thread may call:
 *   - updateBid()
 *   - updateAsk()
 *   - applySnapshot()
 *
 * The live book is owned by the engine thread, which also serves the
 * Validator's copies (Reconciler::requestFreeze), so the live path takes no
 * lock. The internal shared_mutex only matters for books shared across
 * threads in other ways; the *Locked() variants skip it.
 *
 * The IO thread never touches this class directly.
 * ============================================================================
 *
 * ============================================================================
 * INTERFACE DESIGN
 * ============================================================================
 * All methods accept PRE-PARSED numeric values.
 *
 * The OrderBook does NOT parse strings. It does NOT know about JSON,
 * WebSockets, or price_parser.hpp.
 *
 * Parsing of price strings → absolute ticks is the responsibility of the
 * Reconciler/Engine thread.
 * ============================================================================
 */
class OrderBook {
public:
    /**
     * Constructor.
     * @param best_bid_tick  Absolute tick of the best bid from the first REST snapshot
     * @param best_ask_tick  Absolute tick of the best ask from the first REST snapshot
     * @param window_size    Number of ticks per side (default 1,000,000)
     */
    OrderBook(int64_t best_bid_tick, int64_t best_ask_tick, size_t window_size = 1'000'000, std::string label = "");


    // ---------------------------------------------------------------------
    // Snapshot Application (Called exactly once at startup)
    // ---------------------------------------------------------------------

    /**
     * Bulk-load the order book from a REST depth snapshot.
     * @param bids  Vector of {absolute_tick, quantity} pairs
     * @param asks  Vector of {absolute_tick, quantity} pairs
     */
    void applySnapshot(const std::vector<std::pair<int64_t, uint64_t>>& bids,
                       const std::vector<std::pair<int64_t, uint64_t>>& asks);

    // ---------------------------------------------------------------------
    // Delta Application (Called for every WebSocket diff)
    // ---------------------------------------------------------------------

    /**
     * Apply a single bid delta (OVERWRITE semantics).
     * @param abs_tick  Absolute tick value (price * tick_scale)
     * @param quantity  New quantity at this price (0 means delete)
     */
    void updateBid(int64_t abs_tick, uint64_t quantity);

    /**
     * Apply a single ask delta (OVERWRITE semantics).
     * @param abs_tick  Absolute tick value (price * tick_scale)
     * @param quantity  New quantity at this price (0 means delete)
     */
    void updateAsk(int64_t abs_tick, uint64_t quantity);

    // ---------------------------------------------------------------------
    // Read API (Thread-safe for readers if externally synchronized)
    // ---------------------------------------------------------------------

    int64_t bestBid() const;
    int64_t bestAsk() const;
    void reset(int64_t best_bid_tick, int64_t best_ask_tick, size_t window_size = 1'000'000);

    struct ActiveSnapshot {
        std::vector<std::pair<int64_t, uint64_t>> bids;
        std::vector<std::pair<int64_t, uint64_t>> asks;
    };


    // Non-zero updates further than this fraction from the current best price
    // are ignored. Public so ShadowBook applies exactly the same rule.
    static constexpr double MAX_DEPTH_RATIO = 0.50;  // 50% from best

    // Would a non-zero update at this tick pass the depth filter? Same test
    // updateBid()/updateAsk() apply.
    bool acceptsBid(int64_t tick) const {
        const int64_t best = bids.bestAbsTick();
        return best == -1 ||
               static_cast<double>(best - tick) / static_cast<double>(best) <= MAX_DEPTH_RATIO;
    }
    bool acceptsAsk(int64_t tick) const {
        const int64_t best = asks.bestAbsTick();
        return best == -1 ||
               static_cast<double>(tick - best) / static_cast<double>(best) <= MAX_DEPTH_RATIO;
    }

    std::shared_mutex& getMutex() const { return mutex_; }
    ActiveSnapshot snapshotActiveLevels() const;
    ActiveSnapshot snapshotActiveLevelsLocked() const;  // no lock, assumes caller holds mutex_
    void snapshotActiveLevelsInto(ActiveSnapshot& snap) const;  // no lock; reuses snap's capacity

    bool verifyConsistency() const;          // public, locks, then calls Locked version
    bool verifyConsistencyLocked() const;    // no lock, assumes caller holds mutex_
    size_t currentWindowSize() const {
        return std::max(bids.getWindow().size, asks.getWindow().size);
    }
    
    // Inline so applyDelta()'s per-message "already in window" check is free.
    void prepareBidRange(int64_t lo, int64_t hi) { bids.prepareRange(lo, hi); }
    void prepareAskRange(int64_t lo, int64_t hi) { asks.prepareRange(lo, hi); }




    
    
    private:
    SideBook<Side::Bid> bids;
    SideBook<Side::Ask> asks;
    mutable std::shared_mutex mutex_;
    std::string label_; 


};