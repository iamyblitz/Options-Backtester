#pragma once

#include "MarketDataEvent.hpp"

#include <string>

bool parseMarketDataEvent(const std::string& line, MarketDataEvent& event);
