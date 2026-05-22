#include "StandardTask.hpp"

#include "MarketDataEvent.hpp"
#include "Parsing.hpp"

#include <deque>
#include <fstream>
#include <iostream>
#include <vector>

#include <nlohmann/json.hpp>

using json = nlohmann::json;

int runStandardTask(const std::string& input_path) {
    std::ifstream input(input_path);

    if (!input.is_open()) {
        std::cerr << "Error: could not open input file: " << input_path << "\n";
        return 1;
    }

    std::uint64_t line_count = 0;
    std::uint64_t valid_event_count = 0;
    std::uint64_t invalid_line_count = 0;
    std::string line;
    std::string first_timestamp;
    std::string last_timestamp;
    std::vector<MarketDataEvent> first_events;
    std::deque<MarketDataEvent> last_events;
    std::vector<ParseErrorInfo> first_parse_errors;

    while (std::getline(input, line)) {
        ++line_count;

        try {
            MarketDataEvent event;
            parseMarketDataEvent(line, event);
            ++valid_event_count;

            if (first_events.empty()) {
                first_timestamp = event.ts_recv;
            }

            last_timestamp = event.ts_recv;

            if (first_events.size() < 10) {
                first_events.push_back(event);
            }

            last_events.push_back(event);
            if (last_events.size() > 10) {
                last_events.pop_front();
            }
        } catch (const json::exception& error) {
            ++invalid_line_count;

            if (first_parse_errors.size() < 3) {
                first_parse_errors.push_back({line_count, error.what()});
            }
        }
    }

    std::cout << "Input file: " << input_path << "\n";
    std::cout << "\nFirst 10 events:\n";
    for (const MarketDataEvent& event : first_events) {
        processMarketDataEvent(event);
    }

    std::cout << "\nLast 10 events:\n";
    for (const MarketDataEvent& event : last_events) {
        processMarketDataEvent(event);
    }

    std::cout << "\nSummary:\n";
    std::cout << "Lines read: " << line_count << "\n";
    std::cout << "Valid events: " << valid_event_count << "\n";
    std::cout << "Invalid lines: " << invalid_line_count << "\n";
    std::cout << "First timestamp: " << first_timestamp << "\n";
    std::cout << "Last timestamp: " << last_timestamp << "\n";

    if (!first_parse_errors.empty()) {
        std::cout << "\nFirst parse errors:\n";
        for (const ParseErrorInfo& error : first_parse_errors) {
            std::cout << "line=" << error.line_number
                      << " error=\"" << error.message << "\"\n";
        }
    }

    return 0;
}
