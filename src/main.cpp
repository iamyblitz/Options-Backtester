#include "MergerTasks.hpp"
#include "StandardTask.hpp"

#include <exception>
#include <iostream>
#include <string>

void printUsage(const char* program_name) {
    std::cerr << "Usage:\n";
    std::cerr << "  " << program_name << " <path-to-daily-ndjson-file>\n";
    std::cerr << "  " << program_name << " standard <path-to-daily-ndjson-file>\n";
    std::cerr << "  " << program_name << " flat <path-to-folder>\n";
    std::cerr << "  " << program_name << " hierarchy <path-to-folder>\n";
}

int main(int argc, char* argv[]) {
    if (argc == 2) {
        return runStandardTask(argv[1]);
    }

    if (argc != 3) {
        printUsage(argv[0]);
        return 1;
    }

    const std::string mode = argv[1];
    const std::string input_path = argv[2];

    if (mode == "standard") {
        return runStandardTask(input_path);
    }

    try {
        if (mode == "flat") {
            return runFlatMergerTask(input_path);
        }

        if (mode == "hierarchy") {
            return runHierarchyMergerTask(input_path);
        }
    } catch (const std::exception& error) {
        std::cerr << "Error: " << error.what() << "\n";
        return 1;
    }

    std::cerr << "Error: unknown mode: " << mode << "\n";
    printUsage(argv[0]);
    return 1;
}
