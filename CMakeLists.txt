cmake_minimum_required(VERSION 3.16)

project(options_backtester LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(options_backtester
    src/FileDiscovery.cpp
    src/MarketDataEvent.cpp
    src/MergerTasks.cpp
    src/main.cpp
    src/Parsing.cpp
    src/StandardTask.cpp
)

target_include_directories(options_backtester PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party
)
