#include "engine/snapshot_parser.hpp"

#include "utils/json_levels.hpp"
#include "utils/price_parser.hpp"

#include <simdjson.h>

#include <cstring>
#include <exception>

namespace {

thread_local simdjson::ondemand::parser tl_rest_parser;
thread_local std::string tl_padded;  // [json][SIMDJSON_PADDING], reused

simdjson::padded_string_view padded(std::string_view json)
{
    const size_t needed = json.size() + simdjson::SIMDJSON_PADDING;
    if (tl_padded.size() < needed)
        tl_padded.resize(needed);
    std::memcpy(tl_padded.data(), json.data(), json.size());
    std::memset(tl_padded.data() + json.size(), 0, simdjson::SIMDJSON_PADDING);
    return simdjson::padded_string_view(tl_padded.data(), json.size(), tl_padded.size());
}

int countSignificantDecimals(std::string_view str)
{
    const size_t dot = str.find('.');
    if (dot == std::string_view::npos)
        return 0;
    size_t end = str.size() - 1;
    while (end > dot && str[end] == '0')
        --end;
    return end == dot ? 0 : static_cast<int>(end - dot);
}

} // namespace

bool parseDepthSnapshot(std::string_view json,
                        int tick_decimals,
                        int qty_decimals,
                        uint64_t& last_update_id,
                        std::vector<std::pair<int64_t, uint64_t>>& bids,
                        std::vector<std::pair<int64_t, uint64_t>>& asks,
                        std::string& error)
{
    bids.clear();
    asks.clear();
    try {
        auto doc_result = tl_rest_parser.iterate(padded(json));
        if (doc_result.error()) {
            error = std::string("snapshot JSON: ") + simdjson::error_message(doc_result.error());
            return false;
        }
        auto doc = std::move(doc_result).value();

        last_update_id = doc["lastUpdateId"];

        auto parse_side = [&](const char* key, std::vector<std::pair<int64_t, uint64_t>>& out) {
            auto arr = doc[key].get_array();
            for (auto level : arr) {
                std::string_view price, qty;
                readPriceQty(level, price, qty);
                out.emplace_back(parsePriceToTick(price, tick_decimals),
                                 parseQuantityToScaled(qty, qty_decimals));
            }
        };
        parse_side("bids", bids);
        parse_side("asks", asks);
    } catch (const std::exception& e) {
        error = std::string("snapshot parse: ") + e.what();
        return false;
    }

    if (bids.empty() || asks.empty()) {
        error = "snapshot has empty levels";
        return false;
    }
    return true;
}

bool parseExchangeInfo(std::string_view json, SymbolInfo& info, std::string& error)
{
    try {
        auto doc_result = tl_rest_parser.iterate(padded(json));
        if (doc_result.error()) {
            error = std::string("exchangeInfo JSON: ") + simdjson::error_message(doc_result.error());
            return false;
        }
        auto doc = std::move(doc_result).value();

        for (auto sym : doc["symbols"].get_array()) {
            std::string_view name = sym["symbol"].get_string();
            if (name != info.symbol)
                continue;
            for (auto filter : sym["filters"].get_array()) {
                std::string_view type = filter["filterType"].get_string();
                if (type == "PRICE_FILTER")
                    info.tick_decimals = countSignificantDecimals(filter["tickSize"].get_string());
                else if (type == "LOT_SIZE")
                    info.qty_decimals = countSignificantDecimals(filter["stepSize"].get_string());
            }
            return true;
        }
    } catch (const std::exception& e) {
        error = std::string("exchangeInfo parse: ") + e.what();
        return false;
    }
    error = "symbol " + info.symbol + " not found in exchangeInfo";
    return false;
}
