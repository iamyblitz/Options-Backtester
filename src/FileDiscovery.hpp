#pragma once

#include <filesystem>
#include <string>
#include <vector>

std::vector<std::filesystem::path> findMarketDataFiles(const std::string& folder_path);
