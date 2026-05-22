#pragma once

#include <cstdint>
#include <string>

struct MarketDataEvent {
    std::string ts_recv;
    std::string ts_event;
    std::uint32_t instrument_id = 0;
    std::string order_id;
    char side = 'N';
    std::string price;
    std::uint64_t size = 0;
    char action = 'N';
    std::string symbol;
};

struct ParseErrorInfo {
    std::uint64_t line_number = 0;
    std::string message;
};

void processMarketDataEvent(const MarketDataEvent& event);
