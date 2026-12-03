#pragma once

#include "utils/symbol_info.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// Binance REST payloads -> engine types. Shared by the bootstrap worker, the
// Validator and the tests, so every path parses snapshots identically.
// All functions reuse the calling thread's parser and padding buffer, and the
// output vectors' capacity.

// /api/v3/depth -> lastUpdateId + levels as fixed-point ticks/quantities, in
// exchange order (bids best first, asks best first). Returns false and sets
// `error` on malformed input or an empty side.
bool parseDepthSnapshot(std::string_view json,
                        int tick_decimals,
                        int qty_decimals,
                        uint64_t& last_update_id,
                        std::vector<std::pair<int64_t, uint64_t>>& bids,
                        std::vector<std::pair<int64_t, uint64_t>>& asks,
                        std::string& error);

// /api/v3/exchangeInfo -> tick/qty decimals for `info.symbol`.
bool parseExchangeInfo(std::string_view json, SymbolInfo& info, std::string& error);
