#include "FileDiscovery.hpp"

#include <algorithm>
#include <stdexcept>

namespace fs = std::filesystem;

std::vector<fs::path> findMarketDataFiles(const std::string& folder_path) {
    std::vector<fs::path> files;
    const fs::path folder(folder_path);

    if (!fs::exists(folder)) {
        throw std::runtime_error("folder does not exist: " + folder_path);
    }

    if (!fs::is_directory(folder)) {
        throw std::runtime_error("path is not a folder: " + folder_path);
    }

    for (const fs::directory_entry& entry : fs::directory_iterator(folder)) {
        if (!entry.is_regular_file()) {
            continue;
        }

        const fs::path file_path = entry.path();
        if (file_path.filename().string().find(".mbo.json") != std::string::npos) {
            files.push_back(file_path);
        }
    }

    std::sort(files.begin(), files.end());
    return files;
}
