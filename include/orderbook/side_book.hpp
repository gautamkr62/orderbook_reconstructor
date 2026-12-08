#pragma once

#include "price_level.hpp"
#include "zeroed_allocator.hpp"
#include <cstdint>
#include <vector>
#include <algorithm>
#include <stdexcept>
#include <cstdio>
#include <iostream>


// ---------------------------------------------------------------------------
// Logging — single macro so it is trivial to redirect later
// ---------------------------------------------------------------------------
#define SB_LOG(fmt, ...) \
    std::fprintf(stderr, "[SideBook] " fmt "\n", ##__VA_ARGS__)

enum class Side { Bid, Ask };

template <Side S>
class SideBook {
public:


// What is the purpose of Window, here? 
    struct Window {
        int64_t base_tick = 0;
        size_t  size      = 0;
        // Zero pages on demand: only the slots the book touches become resident.
        std::vector<PriceLevel, ZeroedAllocator<PriceLevel>> levels; // flat array; index == relative tick
        std::vector<uint64_t, ZeroedAllocator<uint64_t>>     bitmap; // one bit per level slot
        std::vector<uint64_t, ZeroedAllocator<uint64_t>>     summary; // one bit per non-empty bitmap word
    };

    // Hysteresis: keep 10 % margin around the active range on each side,
    // plus a fixed 1 000-tick floor so tiny books still get breathing room.
    static constexpr double HYSTERESIS_MARGIN_RATIO = 0.30;

    // Uninitialized-use guard: all members have safe defaults.
    SideBook() = default;

    void init(int64_t mid_tick, size_t window_size);
    void updateLevel(int64_t abs_tick, uint64_t quantity);

    // Fast bulk-load for snapshot apply.
    // Sizes the window exactly from the data, writes all levels directly,
    // then recalcs bounds and best once. Zero recenters, one allocation.
    // [band_lo, band_hi]: extra range the window must cover (e.g. the band
    // the depth filter accepts), so ordinary updates never force a recenter.
    // -1 = no extra range on that end.
    void applySnapshot(const std::pair<int64_t, uint64_t>* data, size_t count,
                       int64_t band_lo = -1, int64_t band_hi = -1);

    int64_t       bestAbsTick() const {     
        if constexpr (S == Side::Bid)
            return max_abs_tick;
        else
            return min_abs_tick;
    }
    const Window& getWindow()   const { return window; }

    bool isInBounds    (int64_t abs_tick) const;
    // Is there a resting quantity at this tick?
    bool hasLevel(int64_t abs_tick) const {
        const int64_t rel = abs_tick - window.base_tick;
        return rel >= 0 && rel < static_cast<int64_t>(window.levels.size()) &&
               window.levels[static_cast<size_t>(rel)].quantity != 0;
    }
    bool shouldRecenter(int64_t abs_tick) const;

    void recalcBest();
    void recalcBestFrom(int64_t abs_tick); 
    void recalcBounds();
    void recalcBoundsFrom(int64_t abs_tick); 
    int64_t findBestRelativeFromHint(int64_t rel_hint) const; 

    std::vector<int64_t> activeTicks()        const;
    bool                 verifyConsistency()  const;

    // recenter is public so callers can force a manual rebalance if needed.
    void recenter(int64_t abs_tick, bool include_abs_tick = true);
    void prepareRange(int64_t lo, int64_t hi);
    void rebuildWindow(int64_t lo, int64_t hi);
    void setBestTick(int64_t tick) { best_abs_tick = tick; }

private:
    Window  window;
    int64_t best_abs_tick = -1;
    int64_t min_abs_tick  = -1;   // FIX: explicit initialiser (was uninitialized)
    int64_t max_abs_tick  = -1;   // FIX: explicit initialiser (was uninitialized)

    // Smallest window this side ever allocates (the configured window_size
    // passed to init()). applySnapshot() never goes below it.
    size_t min_window_size_ = 0;

    // Zero every active level, bitmap word and summary word in O(active),
    // walking the summary instead of the whole window.
    void clearActive();

    // Make the depth-filter band resident (see prefaultAroundBest). Matches
    // OrderBook::MAX_DEPTH_RATIO: updates beyond it are rejected anyway.
    static constexpr double kPrefaultBandRatio = 0.50;
    void prefaultAroundBest();

    int64_t findBestRelative() const;
    int64_t findMinRelative() const;
    int64_t findMaxRelative() const;
    // Nearest active slot at/after (at/before) rel. The summary bitmap (one bit
    // per non-empty bitmap word) skips empty regions 4096 ticks at a time, so
    // cost ~ distance in summary words, not window size.
    int64_t findNextRelative(int64_t rel) const;
    int64_t findPrevRelative(int64_t rel) const;
    
    // FIX: single canonical helper for bitmap word count.
    // (size + 63) / 64  is the correct ceiling division.
    // The old init() used (size >> 6) + 1, which allocates one extra word for
    // every size that is an exact multiple of 64, making init and recenter
    // disagree — leading to out-of-bounds bitmap writes.
    static size_t bitmapWords(size_t sz) { return (sz + 63) / 64; }
};

// ---------------------------------------------------------------------------
// Implementation
// ---------------------------------------------------------------------------

template<Side S>
void SideBook<S>::init(int64_t mid_tick, size_t window_size) {
    if (window_size == 0) {
        // SB_LOG("init called with window_size=0; using 2000");
        window_size = 2000;
    }

    min_window_size_ = window_size;
    window.size      = window_size;
    window.base_tick = mid_tick - static_cast<int64_t>(window_size / 2);
    if (window.base_tick < 0) window.base_tick = 0;

    assignZeroed(window.levels, window.size);
    assignZeroed(window.bitmap, bitmapWords(window.size));
    assignZeroed(window.summary, (window.bitmap.size() >> 6) + 1);


    best_abs_tick = -1;
    min_abs_tick  = -1;
    max_abs_tick  = -1;

    // std::cout<<"init mid "<<mid_tick<<" size "<<window.size<<" base "<<window.base_tick<<"\n";

    // SB_LOG("init mid=%lld size=%zu base=%lld",
    //        (long long)mid_tick,
    //        window.size,
    //        (long long)window.base_tick);
};

// ---------------------------------------------------------------------------

template<Side S>
bool SideBook<S>::isInBounds(int64_t abs_tick) const {
    const int64_t rel = abs_tick - window.base_tick;
    return rel >= 0 && rel < static_cast<int64_t>(window.size);
};

// ---------------------------------------------------------------------------

template<Side S>
bool SideBook<S>::shouldRecenter(int64_t abs_tick) const {
    // std::cout<<"ShouldRecenter is called\n";
    // std::cout<<"window.size() -> "<<window.size<<"\n"; 
    if (window.size == 0)
        return true;
    // Compute what the active range would be after this tick is included.
    int64_t lo = (min_abs_tick == -1) ? abs_tick : std::min(min_abs_tick, abs_tick);
    int64_t hi = (max_abs_tick == -1) ? abs_tick : std::max(max_abs_tick, abs_tick);

    const int64_t active_range = hi - lo;
    const int64_t margin =
        static_cast<int64_t>(static_cast<double>(active_range) * HYSTERESIS_MARGIN_RATIO)
        + 1000;
    const int64_t required_size = active_range + 2 * margin + 1;

    return required_size > static_cast<int64_t>(window.size);
};

// ---------------------------------------------------------------------------

template<Side S>
int64_t SideBook<S>::findBestRelative() const {
    if constexpr (S == Side::Bid)
        return findMaxRelative();
    else
        return findMinRelative();

}


template<Side S>
int64_t SideBook<S>::findMinRelative() const {
    return findNextRelative(0);
}

template<Side S>
int64_t SideBook<S>::findMaxRelative() const {
    return findPrevRelative(static_cast<int64_t>(window.size) - 1);
}

template<Side S>
int64_t SideBook<S>::findNextRelative(int64_t rel) const {
    if (rel < 0)
        rel = 0;
    if (rel >= static_cast<int64_t>(window.size))
        return -1;

    // Rest of rel's own word.
    const size_t w = static_cast<size_t>(rel) >> 6u;
    const uint64_t word = window.bitmap[w] & (~0ULL << (rel & 63));
    if (word != 0)
        return (static_cast<int64_t>(w) << 6) + __builtin_ctzll(word);

    // Following words, located through the summary.
    const size_t next_w = w + 1;
    if (next_w >= window.bitmap.size())
        return -1;

    size_t sw = next_w >> 6u;
    uint64_t sword = window.summary[sw] & (~0ULL << (next_w & 63u));
    while (sword == 0) {
        if (++sw >= window.summary.size())
            return -1;
        sword = window.summary[sw];
    }

    const size_t bw = (sw << 6u) + static_cast<size_t>(__builtin_ctzll(sword));
    return (static_cast<int64_t>(bw) << 6) + __builtin_ctzll(window.bitmap[bw]);
}

template<Side S>
int64_t SideBook<S>::findPrevRelative(int64_t rel) const {
    if (rel >= static_cast<int64_t>(window.size))
        rel = static_cast<int64_t>(window.size) - 1;
    if (rel < 0)
        return -1;

    // Bits at/below rel in its own word.
    const size_t w = static_cast<size_t>(rel) >> 6u;
    const unsigned b = static_cast<unsigned>(rel & 63);
    const uint64_t keep = (b == 63) ? ~0ULL : ((1ULL << (b + 1)) - 1);
    const uint64_t word = window.bitmap[w] & keep;
    if (word != 0)
        return (static_cast<int64_t>(w) << 6) + (63 - __builtin_clzll(word));

    // Preceding words, located through the summary.
    if (w == 0)
        return -1;
    const size_t prev_w = w - 1;

    size_t sw = prev_w >> 6u;
    const unsigned sb = static_cast<unsigned>(prev_w & 63u);
    uint64_t sword = window.summary[sw] & ((sb == 63) ? ~0ULL : ((1ULL << (sb + 1)) - 1));
    while (sword == 0) {
        if (sw == 0)
            return -1;
        sword = window.summary[--sw];
    }

    const size_t bw = (sw << 6u) + static_cast<size_t>(63 - __builtin_clzll(sword));
    return (static_cast<int64_t>(bw) << 6) + (63 - __builtin_clzll(window.bitmap[bw]));
}


// template<Side S>
// int64_t SideBook<S>::findBestRelativeFromHint(int64_t rel_hint) const {
//     const int64_t word_idx = rel_hint >> 6;
//     const int bit = static_cast<int>(rel_hint & 63);

//     if constexpr (S == Side::Bid) {

//         // New best must be BELOW the deleted level.
//         for (int64_t w = word_idx; w >= 0; --w) {
//             uint64_t word = window.bitmap[static_cast<size_t>(w)];

//             if (w == word_idx) {
//                 word &= (bit == 0)
//                     ? 0ULL
//                     : ((1ULL << bit) - 1ULL);
//             }

//             if (word != 0) {
//                 return (w << 6) +
//                        (63 - __builtin_clzll(word));
//             }
//         }

//     } else {

//         // New best must be ABOVE the deleted level.
//         for (int64_t w = word_idx;
//              w < static_cast<int64_t>(window.bitmap.size());
//              ++w) {

//             uint64_t word = window.bitmap[static_cast<size_t>(w)];

//             if (w == word_idx) {
//                 if (bit == 63)
//                     word = 0;
//                 else
//                     word &= ~((1ULL << (bit + 1)) - 1ULL);
//             }

//             if (word != 0) {
//                 return (w << 6) +
//                        __builtin_ctzll(word);
//             }
//         }
//     }

//     return -1;
// }

// template<Side S>
// void SideBook<S>::recalcBestFrom(int64_t abs_tick) {
//     const int64_t rel_hint =
//         abs_tick - window.base_tick;

//     const int64_t rel_idx =
//         findBestRelativeFromHint(rel_hint);

//     best_abs_tick =
//         (rel_idx != -1)
//             ? window.base_tick + rel_idx
//             : -1;
// }

// ---------------------------------------------------------------------------
template<Side S>
inline void SideBook<S>::updateLevel(int64_t abs_tick, uint64_t quantity)
{
    const int64_t rel = abs_tick - window.base_tick;

    // This should be impossible for positive-quantity updates because
    // applyDelta() prepared the complete delta range beforehand.
    //
    // Out-of-window deletions are simply ignored.
    if (static_cast<uint64_t>(rel) >= window.size) {
        return;
    }

    const size_t idx  = static_cast<size_t>(rel);
    const size_t word = idx >> 6u;
    const uint64_t mask = 1ULL << (idx & 63u);

    PriceLevel& level = window.levels[idx];

    const bool was_active = (level.quantity != 0);

    // ------------------------------------------------------------------
    // INSERT / UPDATE
    // ------------------------------------------------------------------
    if (quantity != 0) {
        level.quantity = quantity;

        // Existing level: nothing else to do.
        if (was_active)
            return;
        // New active level.
        window.bitmap[word] |= mask;
        window.summary[word >> 6] |= 1ULL << (word & 63);

        if (min_abs_tick == -1) {
            min_abs_tick = abs_tick;
            max_abs_tick = abs_tick;
        } else {
            min_abs_tick = std::min(min_abs_tick, abs_tick);
            max_abs_tick = std::max(max_abs_tick, abs_tick);
        }
        best_abs_tick = bestAbsTick();

        return;
    }

    // ------------------------------------------------------------------
    // DELETE
    // ------------------------------------------------------------------
    if (!was_active)
        return;

    level.quantity = 0;
    window.bitmap[word] &= ~mask;
    if (window.bitmap[word] == 0)
        window.summary[word >> 6] &= ~(1ULL << (word & 63));

    // Only deleting an endpoint moves a bound; search inward from it.
    if (abs_tick == min_abs_tick) {
        const int64_t r = findNextRelative(rel + 1);
        min_abs_tick = (r == -1) ? -1 : window.base_tick + r;
    }
    if (abs_tick == max_abs_tick) {
        const int64_t r = findPrevRelative(rel - 1);
        max_abs_tick = (r == -1) ? -1 : window.base_tick + r;
    }
    if (min_abs_tick == -1 || max_abs_tick == -1)
        min_abs_tick = max_abs_tick = -1;
    best_abs_tick = bestAbsTick();
}
// ---------------------------------------------------------------------------

template<Side S>
void SideBook<S>::prepareRange(int64_t required_lo, int64_t required_hi)
{
    // Caller should pass a valid range.

    // std::cout<<"prepareRange: required_lo="<<required_lo<<" required_hi="<<required_hi<<"\n";

    if (required_lo > required_hi)
        std::swap(required_lo, required_hi);

    // If the existing window already contains the entire required range,
    // nothing needs to be done.
    const int64_t window_end =
        window.base_tick + static_cast<int64_t>(window.size);

    if (__builtin_expect(window.size != 0 &&
                         required_lo >= window.base_tick &&
                         required_hi < window_end, 1)) {
        return;
    }
    rebuildWindow(required_lo, required_hi);
}

// Out-of-line slow path: keeps prepareRange()'s fast check small enough to inline.
template<Side S>
[[gnu::noinline, gnu::cold]] void SideBook<S>::rebuildWindow(int64_t required_lo, int64_t required_hi)
{
    // SB_LOG("prepareRange: recenter lo=%lld hi=%lld", (long long)required_lo, (long long)required_hi);

    // ---------------------------------------------------------------
    // Build the complete range that must survive the recenter:
    //
    //   existing active levels
    //             +
    //   levels required by this delta
    // ---------------------------------------------------------------
    int64_t lo = required_lo;
    int64_t hi = required_hi;

    if (min_abs_tick != -1) {
        lo = std::min(lo, min_abs_tick);
        hi = std::max(hi, max_abs_tick);
    }

    const int64_t active_range = hi - lo;

    const int64_t margin =
        static_cast<int64_t>(
            static_cast<double>(active_range) *
            HYSTERESIS_MARGIN_RATIO
        ) + 10'000;

    // Never shrink below the configured window: the next snapshot would have
    // to reallocate it on the owning shard.
    const int64_t MIN_WINDOW_SIZE = std::max<int64_t>(1'000'000, static_cast<int64_t>(min_window_size_));

    const int64_t new_size =
        std::max(
            active_range + 2 * margin + 1,
            MIN_WINDOW_SIZE
        );

    // Put the active range roughly in the middle of the window.
    const int64_t new_base =
        std::max<int64_t>(0, lo - margin);

    Window new_window;

    new_window.base_tick = new_base;
    new_window.size      = static_cast<size_t>(new_size);

    assignZeroed(new_window.levels, new_window.size);
    assignZeroed(new_window.bitmap, bitmapWords(new_window.size));
    assignZeroed(new_window.summary, (new_window.bitmap.size() + 63) / 64);

    // ---------------------------------------------------------------
    // Copy existing active levels into the new coordinate system.
    // ---------------------------------------------------------------
    for (size_t w = 0; w < window.bitmap.size(); ++w) {
        uint64_t bits = window.bitmap[w];

        while (bits != 0) {
            const unsigned bit = __builtin_ctzll(bits);
            bits &= bits - 1;

            const size_t old_idx =
                (w << 6u) + static_cast<size_t>(bit);

            if (old_idx >= window.levels.size())
                continue;

            const int64_t abs_tick =
                window.base_tick +
                static_cast<int64_t>(old_idx);

            const int64_t new_rel =
                abs_tick - new_window.base_tick;

            // This should never happen because [lo, hi] contains
            // the entire existing active range.
            if (new_rel < 0 ||
                new_rel >= static_cast<int64_t>(new_window.size))
                continue;

            const size_t new_idx =
                static_cast<size_t>(new_rel);

            new_window.levels[new_idx] = window.levels[old_idx];

            const size_t new_word = new_idx >> 6u;

            new_window.bitmap[new_word] |=
                1ULL << (new_idx & 63u);
            new_window.summary[new_word >> 6] |=
                1ULL << (new_word & 63u);
        }
    }
    window = std::move(new_window);
};


// ---------------------------------------------------------------------------
template<Side S>
void SideBook<S>::recalcBounds()
{
    const int64_t lo = findMinRelative();
    const int64_t hi = findMaxRelative();

    min_abs_tick = (lo == -1) ? -1 : window.base_tick + lo;
    max_abs_tick = (hi == -1) ? -1 : window.base_tick + hi;
    best_abs_tick = bestAbsTick();
}


// New: scan inward from the deleted endpoint only.
// template<Side S>
// void SideBook<S>::recalcBoundsFrom(int64_t abs_tick) {
//     const int64_t rel = abs_tick - window.base_tick;
//     if (rel < 0 || rel >= static_cast<int64_t>(window.size)) return;

//     const bool was_min = (abs_tick == min_abs_tick);
//     const bool was_max = (abs_tick == max_abs_tick);

//     const size_t deleted_word = static_cast<size_t>(rel) >> 6u;
//     const int    deleted_bit  = static_cast<int>(rel & 63);

//     if (was_min) {
//         min_abs_tick = -1;

//         // --- Step 1: finish scanning the deleted word itself (cheap, same as before) ---
//         {
//             uint64_t word = window.bitmap[deleted_word];
//             word &= (deleted_bit == 63) ? 0ULL : ~((1ULL << (deleted_bit + 1)) - 1ULL);
//             if (word != 0) {
//                 const size_t idx = (deleted_word << 6u) + static_cast<size_t>(__builtin_ctzll(word));
//                 if (idx < window.size)
//                     min_abs_tick = window.base_tick + static_cast<int64_t>(idx);
//             }
//         }

//         // --- Step 2: if nothing left in that word, use the summary to jump forward ---
//         if (min_abs_tick == -1) {
//             size_t sw = (deleted_word + 1) >> 6u;      // summary word covering the next bitmap word
//             const int start_sbit = static_cast<int>((deleted_word + 1) & 63);
//             const size_t summary_words = window.summary.size();

//             uint64_t sword = (sw < summary_words)
//                 ? (window.summary[sw] & (start_sbit == 0 ? ~0ULL : (~0ULL << start_sbit)))
//                 : 0ULL;

//             while (sword == 0 && ++sw < summary_words)
//                 sword = window.summary[sw];

//             if (sword != 0) {
//                 const size_t word_idx = (sw << 6u) + static_cast<size_t>(__builtin_ctzll(sword));
//                 if (word_idx < window.bitmap.size()) {
//                     uint64_t word = window.bitmap[word_idx];
//                     if (word != 0) {
//                         const size_t idx = (word_idx << 6u) + static_cast<size_t>(__builtin_ctzll(word));
//                         if (idx < window.size)
//                             min_abs_tick = window.base_tick + static_cast<int64_t>(idx);
//                     }
//                 }
//             }
//         }
//     }

//     if (was_max) {
//         max_abs_tick = -1;

//         // --- Step 1: finish scanning the deleted word itself ---
//         {
//             uint64_t word = window.bitmap[deleted_word];
//             word &= (deleted_bit == 0) ? 0ULL : ((1ULL << deleted_bit) - 1ULL);
//             if (word != 0) {
//                 const size_t idx = (deleted_word << 6u) + static_cast<size_t>(63 - __builtin_clzll(word));
//                 if (idx < window.size)
//                     max_abs_tick = window.base_tick + static_cast<int64_t>(idx);
//             }
//         }

//         // --- Step 2: use the summary to jump backward ---
//         if (max_abs_tick == -1 && deleted_word > 0) {
//             int64_t sw = static_cast<int64_t>(deleted_word - 1) >> 6;
//             const int start_sbit = static_cast<int>((deleted_word - 1) & 63);

//             uint64_t sword = window.summary[static_cast<size_t>(sw)]
//                               & ((start_sbit == 63) ? ~0ULL : ((1ULL << (start_sbit + 1)) - 1ULL));

//             while (sword == 0 && --sw >= 0)
//                 sword = window.summary[static_cast<size_t>(sw)];

//             if (sword != 0) {
//                 const size_t word_idx = (static_cast<size_t>(sw) << 6u)
//                                        + static_cast<size_t>(63 - __builtin_clzll(sword));
//                 if (word_idx < window.bitmap.size()) {
//                     uint64_t word = window.bitmap[word_idx];
//                     if (word != 0) {
//                         const size_t idx = (word_idx << 6u) + static_cast<size_t>(63 - __builtin_clzll(word));
//                         if (idx < window.size)
//                             max_abs_tick = window.base_tick + static_cast<int64_t>(idx);
//                     }
//                 }
//             }
//         }
//     }
// };
// ---------------------------------------------------------------------------

template<Side S>
std::vector<int64_t> SideBook<S>::activeTicks() const {
    std::vector<int64_t> ticks;
    for (size_t w = 0; w < window.bitmap.size(); ++w) {
        uint64_t word = window.bitmap[w];
        while (word) {
            const int    bit     = __builtin_ctzll(word);
            const int64_t rel   = (static_cast<int64_t>(w) << 6) + bit;
            word &= word - 1;
            ticks.push_back(window.base_tick + rel);
        }
    }
    std::sort(ticks.begin(), ticks.end());
    return ticks;
};

// ---------------------------------------------------------------------------

template<Side S>
void SideBook<S>::clearActive()
{
    for (size_t sw = 0; sw < window.summary.size(); ++sw) {
        uint64_t sword = window.summary[sw];
        while (sword) {
            const size_t w = (sw << 6u) + static_cast<size_t>(__builtin_ctzll(sword));
            sword &= sword - 1;
            if (w >= window.bitmap.size())
                continue;
            uint64_t word = window.bitmap[w];
            while (word) {
                const size_t idx = (w << 6u) + static_cast<size_t>(__builtin_ctzll(word));
                word &= word - 1;
                if (idx < window.levels.size())
                    window.levels[idx].quantity = 0;
            }
            window.bitmap[w] = 0;
        }
        window.summary[sw] = 0;
    }
    best_abs_tick = -1;
    min_abs_tick  = -1;
    max_abs_tick  = -1;
}

// Rebuild this side from a REST depth snapshot. Reuses the current window
// whenever it is large enough: only the previously active levels are cleared
// (O(active)), so a resync costs microseconds instead of re-zeroing the whole
// window. Allocates only when the snapshot needs a larger window than any
// held so far, and never below min_window_size_ (the configured size).
template<Side S>
void SideBook<S>::applySnapshot(const std::pair<int64_t, uint64_t>* data, size_t count,
                                int64_t band_lo, int64_t band_hi) {
    clearActive();

    if (count == 0)
        return;  // empty side: keep the (now empty) window so later updates stay in bounds

    int64_t lo = data[0].first;
    int64_t hi = data[0].first;
    for (size_t i = 1; i < count; ++i) {
        const int64_t tick = data[i].first;
        if (tick < lo) lo = tick;
        if (tick > hi) hi = tick;
    }

    const int64_t active_range = hi - lo;
    const int64_t margin =
            static_cast<int64_t>(static_cast<double>(active_range) * HYSTERESIS_MARGIN_RATIO) + 20000;

    // Cover the snapshot plus hysteresis, and the requested band, so a later
    // in-band update never lands outside the window (a recenter allocates
    // and copies the whole window: ~10 ms for a 20M-slot side).
    int64_t lo_req = lo - margin;
    int64_t hi_req = hi + margin;
    if (band_lo >= 0) lo_req = std::min(lo_req, band_lo);
    if (band_hi >= 0) hi_req = std::max(hi_req, band_hi);

    int64_t new_base = lo_req;
    if (new_base < 0) new_base = 0;

    int64_t needed = std::max<int64_t>(hi_req - new_base + 1, static_cast<int64_t>(min_window_size_));
    if (needed <= 0 || needed > 100'000'000LL)
        throw std::runtime_error("applySnapshot: window size out of range");

    // Spread any spare room evenly below and above the required range, so a
    // price move in either direction stays inside the window.
    auto placeBase = [&](size_t size) {
        const int64_t slack = static_cast<int64_t>(size) - (hi_req - lo_req + 1);
        int64_t base = lo_req - std::max<int64_t>(slack, 0) / 2;
        window.base_tick = base < 0 ? 0 : base;
    };

    if (window.levels.size() < static_cast<size_t>(needed)) {
        window.size = static_cast<size_t>(needed);
        assignZeroed(window.levels, window.size);
        assignZeroed(window.bitmap, bitmapWords(window.size));
        assignZeroed(window.summary, (window.bitmap.size() + 63) / 64);
    } else {
        // Every slot is zero after clearActive(): rebasing is just a new origin.
        window.size = window.levels.size();
    }
    placeBase(window.size);
    (void)new_base;

    for (size_t i = 0; i < count; ++i) {
        const int64_t tick = data[i].first;
        const uint64_t qty = data[i].second;
        if (qty == 0)
            continue;

        const size_t idx = static_cast<size_t>(tick - window.base_tick);
        window.levels[idx].quantity = qty;

        const size_t word = idx >> 6;
        window.bitmap[word] |= 1ULL << (idx & 63);
        window.summary[word >> 6] |= 1ULL << (word & 63);

        if (min_abs_tick == -1) {
            min_abs_tick = max_abs_tick = tick;
        } else {
            min_abs_tick = std::min(min_abs_tick, tick);
            max_abs_tick = std::max(max_abs_tick, tick);
        }
    }
    best_abs_tick = bestAbsTick();
    prefaultAroundBest();
}

// The window's memory is mapped lazily (ZeroedAllocator, huge-page advised):
// a page becomes resident on its first write, and a first write into a fresh
// 2 MB huge page costs ~170 us (the kernel zeroes it) on the owning shard.
// So the snapshot makes every page of the depth-filter band resident now:
// every update the book can accept lands inside that band (further ones are
// rejected), so no live message ever takes a page fault. Bids: [best x
// (1 - ratio), best + slack]; asks: [best - slack, best x (1 + ratio)].
// Pages already resident (a resync) cost only the touch loop.
template<Side S>
void SideBook<S>::prefaultAroundBest()
{
    const int64_t best = bestAbsTick();
    if (best <= 0 || window.levels.empty())
        return;
    const int64_t band = static_cast<int64_t>(static_cast<double>(best) * kPrefaultBandRatio);
    const int64_t slack = std::max<int64_t>(4096, best / 100);
    int64_t lo_tick, hi_tick;
    if constexpr (S == Side::Bid) { lo_tick = best - band; hi_tick = best + slack; }
    else                          { lo_tick = best - slack; hi_tick = best + band; }

    const int64_t lo = std::max<int64_t>(lo_tick - window.base_tick, 0);
    const int64_t hi = std::min<int64_t>(hi_tick - window.base_tick, static_cast<int64_t>(window.levels.size()) - 1);
    if (lo > hi)
        return;

    constexpr size_t kLevelsPerPage = 4096 / sizeof(PriceLevel);
    for (int64_t i = lo; i <= hi; i += static_cast<int64_t>(kLevelsPerPage)) {
        volatile uint64_t* q = &window.levels[static_cast<size_t>(i)].quantity;
        *q = *q;  // same value; the write makes the page resident
    }
    constexpr size_t kWordsPerPage = 4096 / sizeof(uint64_t);
    const size_t w_hi = std::min(static_cast<size_t>(hi) >> 6, window.bitmap.size() - 1);
    for (size_t w = static_cast<size_t>(lo) >> 6; w <= w_hi; w += kWordsPerPage) {
        volatile uint64_t* b = &window.bitmap[w];
        *b = *b;
    }
    // The summary is small (one bit per bitmap word): touch all of it.
    for (size_t w = 0; w < window.summary.size(); w += kWordsPerPage) {
        volatile uint64_t* b = &window.summary[w];
        *b = *b;
    }
}
// ---------------------------------------------------------------------------

template<Side S>
bool SideBook<S>::verifyConsistency() const {
    for (size_t idx = 0; idx < window.levels.size(); ++idx) {
        const bool active  = (window.levels[idx].quantity != 0);
        const bool bit_set =
            (window.bitmap[idx >> 6u] & (1ULL << (idx & 63u))) != 0;
        if (active != bit_set) {
            // SB_LOG("verifyConsistency: mismatch at rel_idx=%zu (active=%d bit=%d)",
            //        idx, (int)active, (int)bit_set);
            return false;
        }
    }
    return true;
};

// ---------------------------------------------------------------------------

using BidSide = SideBook<Side::Bid>;
using AskSide = SideBook<Side::Ask>;