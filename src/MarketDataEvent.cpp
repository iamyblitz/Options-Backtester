#include "MarketDataEvent.hpp"

#include <iostream>

void processMarketDataEvent(const MarketDataEvent& event) {
    std::cout << "ts_recv=" << event.ts_recv
              << " ts_event=" << event.ts_event
              << " instrument_id=" << event.instrument_id
              << " order_id=" << event.order_id
              << " side=" << event.side
              << " price=" << event.price
              << " size=" << event.size
              << " action=" << event.action
              << " symbol=\"" << event.symbol << "\"\n";
}
