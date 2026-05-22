#include "Parsing.hpp"

#include <nlohmann/json.hpp>

using json = nlohmann::json;

bool parseMarketDataEvent(const std::string& line, MarketDataEvent& event) {
    const json message = json::parse(line);
    const json& header = message.at("hd");

    event.ts_recv = message.at("ts_recv").get<std::string>();
    event.ts_event = header.at("ts_event").get<std::string>();
    event.instrument_id = header.at("instrument_id").get<std::uint32_t>();
    event.order_id = message.at("order_id").get<std::string>();
    event.side = message.at("side").get<std::string>().at(0);

    if (message.at("price").is_null()) {
        event.price = "null";
    } else {
        event.price = message.at("price").get<std::string>();
    }

    event.size = message.at("size").get<std::uint64_t>();
    event.action = message.at("action").get<std::string>().at(0);
    event.symbol = message.at("symbol").get<std::string>();

    return true;
}
