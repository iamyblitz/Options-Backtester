#include "MergerTasks.hpp"

#include "FileDiscovery.hpp"
#include "MarketDataEvent.hpp"
#include "Parsing.hpp"

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <stdexcept>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

struct QueuedEvent {
    MarketDataEvent event;
    std::size_t file_index = 0;
};

struct QueuedEventCompare {
    bool operator()(const QueuedEvent& left, const QueuedEvent& right) const {
        if (left.event.ts_recv != right.event.ts_recv) {
            return left.event.ts_recv > right.event.ts_recv;
        }

        if (left.event.ts_event != right.event.ts_event) {
            return left.event.ts_event > right.event.ts_event;
        }

        return left.file_index > right.file_index;
    }
};

struct MergeStats {
    std::uint64_t total_events = 0;
    std::uint64_t order_violations = 0;
    std::string first_timestamp;
    std::string last_timestamp;
    std::vector<MarketDataEvent> first_events;
    std::deque<MarketDataEvent> last_events;
};

struct MergeResult {
    MergeStats stats;
    double elapsed_seconds = 0.0;
};

bool isEarlierOrSameTimestamp(const MarketDataEvent& left, const MarketDataEvent& right) {
    if (left.ts_recv != right.ts_recv) {
        return left.ts_recv < right.ts_recv;
    }

    if (left.ts_event != right.ts_event) {
        return left.ts_event < right.ts_event;
    }

    return left.order_id <= right.order_id;
}

class EventStream {
public:
    virtual ~EventStream() = default;
    virtual bool next(MarketDataEvent& event) = 0;
};

class BoundedEventQueue {
public:
    explicit BoundedEventQueue(std::size_t capacity)
        : capacity_(capacity) {}

    bool push(MarketDataEvent event) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_full_.wait(lock, [this] {
            return closed_ || queue_.size() < capacity_;
        });

        if (closed_) {
            return false;
        }

        queue_.push(std::move(event));
        not_empty_.notify_one();
        return true;
    }

    bool pop(MarketDataEvent& event) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_empty_.wait(lock, [this] {
            return closed_ || !queue_.empty();
        });

        if (queue_.empty()) {
            return false;
        }

        event = std::move(queue_.front());
        queue_.pop();
        not_full_.notify_one();
        return true;
    }

    void close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }

        not_empty_.notify_all();
        not_full_.notify_all();
    }

private:
    std::size_t capacity_;
    std::queue<MarketDataEvent> queue_;
    std::mutex mutex_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    bool closed_ = false;
};

class QueueEventStream : public EventStream {
public:
    explicit QueueEventStream(std::shared_ptr<BoundedEventQueue> queue)
        : queue_(std::move(queue)) {}

    bool next(MarketDataEvent& event) override {
        return queue_->pop(event);
    }

private:
    std::shared_ptr<BoundedEventQueue> queue_;
};

class FileEventStream : public EventStream {
public:
    explicit FileEventStream(const fs::path& file_path)
        : input_(file_path), file_path_(file_path) {
        if (!input_.is_open()) {
            throw std::runtime_error("could not open input file: " + file_path.string());
        }
    }

    bool next(MarketDataEvent& event) override {
        std::string line;

        if (!std::getline(input_, line)) {
            return false;
        }

        ++line_number_;
        parseMarketDataEvent(line, event);
        return true;
    }

private:
    std::ifstream input_;
    fs::path file_path_;
    std::uint64_t line_number_ = 0;
};

class BinaryMergeStream : public EventStream {
public:
    BinaryMergeStream(std::unique_ptr<EventStream> left, std::unique_ptr<EventStream> right)
        : left_(std::move(left)), right_(std::move(right)) {}

    bool next(MarketDataEvent& event) override {
        loadLeftIfNeeded();
        loadRightIfNeeded();

        if (!left_event_.has_value() && !right_event_.has_value()) {
            return false;
        }

        if (!right_event_.has_value()) {
            event = *left_event_;
            left_event_.reset();
            return true;
        }

        if (!left_event_.has_value()) {
            event = *right_event_;
            right_event_.reset();
            return true;
        }

        if (isEarlierOrSameTimestamp(*left_event_, *right_event_)) {
            event = *left_event_;
            left_event_.reset();
        } else {
            event = *right_event_;
            right_event_.reset();
        }

        return true;
    }

private:
    void loadLeftIfNeeded() {
        if (left_done_ || left_event_.has_value()) {
            return;
        }

        MarketDataEvent event;
        if (left_->next(event)) {
            left_event_ = event;
        } else {
            left_done_ = true;
        }
    }

    void loadRightIfNeeded() {
        if (right_done_ || right_event_.has_value()) {
            return;
        }

        MarketDataEvent event;
        if (right_->next(event)) {
            right_event_ = event;
        } else {
            right_done_ = true;
        }
    }

    std::unique_ptr<EventStream> left_;
    std::unique_ptr<EventStream> right_;
    std::optional<MarketDataEvent> left_event_;
    std::optional<MarketDataEvent> right_event_;
    bool left_done_ = false;
    bool right_done_ = false;
};

std::unique_ptr<EventStream> buildHierarchyStream(
    const std::vector<fs::path>& files,
    std::size_t begin,
    std::size_t end
) {
    if (end - begin == 1) {
        return std::make_unique<FileEventStream>(files[begin]);
    }

    const std::size_t middle = begin + (end - begin) / 2;
    return std::make_unique<BinaryMergeStream>(
        buildHierarchyStream(files, begin, middle),
        buildHierarchyStream(files, middle, end)
    );
}

std::unique_ptr<EventStream> buildHierarchyStream(
    const std::vector<std::shared_ptr<BoundedEventQueue>>& queues,
    std::size_t begin,
    std::size_t end
) {
    if (end - begin == 1) {
        return std::make_unique<QueueEventStream>(queues[begin]);
    }

    const std::size_t middle = begin + (end - begin) / 2;
    return std::make_unique<BinaryMergeStream>(
        buildHierarchyStream(queues, begin, middle),
        buildHierarchyStream(queues, middle, end)
    );
}

void produceFileEvents(const fs::path& file_path, BoundedEventQueue& queue) {
    std::ifstream input(file_path);

    if (!input.is_open()) {
        throw std::runtime_error("could not open input file: " + file_path.string());
    }

    std::string line;
    while (std::getline(input, line)) {
        MarketDataEvent event;
        parseMarketDataEvent(line, event);

        if (!queue.push(std::move(event))) {
            return;
        }
    }
}

void startProducerThreads(
    const std::vector<fs::path>& files,
    std::vector<std::shared_ptr<BoundedEventQueue>>& queues,
    std::vector<std::thread>& producers,
    std::vector<std::exception_ptr>& producer_errors
) {
    constexpr std::size_t queue_capacity = 4096;

    queues.reserve(files.size());
    producers.reserve(files.size());
    producer_errors.resize(files.size());

    for (std::size_t file_index = 0; file_index < files.size(); ++file_index) {
        queues.push_back(std::make_shared<BoundedEventQueue>(queue_capacity));

        producers.emplace_back([&, file_index] {
            try {
                produceFileEvents(files[file_index], *queues[file_index]);
            } catch (...) {
                producer_errors[file_index] = std::current_exception();
            }

            queues[file_index]->close();
        });
    }
}

void joinProducerThreads(
    std::vector<std::thread>& producers,
    const std::vector<std::exception_ptr>& producer_errors
) {
    for (std::thread& producer : producers) {
        if (producer.joinable()) {
            producer.join();
        }
    }

    for (const std::exception_ptr& error : producer_errors) {
        if (error) {
            std::rethrow_exception(error);
        }
    }
}

bool readNextValidEvent(
    std::ifstream& input,
    std::size_t file_index,
    std::uint64_t& line_number,
    QueuedEvent& queued_event
) {
    std::string line;

    while (std::getline(input, line)) {
        ++line_number;

        MarketDataEvent event;
        parseMarketDataEvent(line, event);
        queued_event = {event, file_index};
        return true;
    }

    return false;
}

void updateMergeStats(MergeStats& stats, const MarketDataEvent& event) {
    if (stats.total_events == 0) {
        stats.first_timestamp = event.ts_recv;
    } else if (event.ts_recv < stats.last_timestamp) {
        ++stats.order_violations;
    }

    stats.last_timestamp = event.ts_recv;
    ++stats.total_events;

    if (stats.first_events.size() < 10) {
        stats.first_events.push_back(event);
    }

    stats.last_events.push_back(event);
    if (stats.last_events.size() > 10) {
        stats.last_events.pop_front();
    }
}

void printMergeResult(
    const std::string& title,
    const std::string& folder_path,
    std::size_t file_count,
    const MergeStats& stats,
    double elapsed_seconds
) {
    const double throughput = elapsed_seconds > 0.0
        ? static_cast<double>(stats.total_events) / elapsed_seconds
        : 0.0;

    std::cout << title << "\n";
    std::cout << "Input folder: " << folder_path << "\n";
    std::cout << "Market data files: " << file_count << "\n";

    std::cout << "\nFirst 10 merged events:\n";
    for (const MarketDataEvent& event : stats.first_events) {
        processMarketDataEvent(event);
    }

    std::cout << "\nLast 10 merged events:\n";
    for (const MarketDataEvent& event : stats.last_events) {
        processMarketDataEvent(event);
    }

    std::cout << "\nSummary:\n";
    std::cout << "Total events: " << stats.total_events << "\n";
    std::cout << "Order violations: " << stats.order_violations << "\n";
    std::cout << "First timestamp: " << stats.first_timestamp << "\n";
    std::cout << "Last timestamp: " << stats.last_timestamp << "\n";
    std::cout << "Wall-clock seconds: " << elapsed_seconds << "\n";
    std::cout << "Throughput events/sec: " << throughput << "\n";
}

MergeResult runFlatMerge(const std::vector<fs::path>& files) {
    MergeStats stats;
    std::priority_queue<QueuedEvent, std::vector<QueuedEvent>, QueuedEventCompare> queue;
    std::vector<std::shared_ptr<BoundedEventQueue>> queues;
    std::vector<std::thread> producers;
    std::vector<std::exception_ptr> producer_errors;

    const auto start_time = std::chrono::steady_clock::now();
    startProducerThreads(files, queues, producers, producer_errors);

    for (std::size_t file_index = 0; file_index < queues.size(); ++file_index) {
        MarketDataEvent event;
        if (queues[file_index]->pop(event)) {
            queue.push({event, file_index});
        }
    }

    while (!queue.empty()) {
        const QueuedEvent next_event = queue.top();
        queue.pop();

        updateMergeStats(stats, next_event.event);

        MarketDataEvent replacement_event;
        if (queues[next_event.file_index]->pop(replacement_event)) {
            queue.push({replacement_event, next_event.file_index});
        }
    }

    joinProducerThreads(producers, producer_errors);

    const auto end_time = std::chrono::steady_clock::now();
    const std::chrono::duration<double> elapsed = end_time - start_time;

    return {stats, elapsed.count()};
}

MergeResult runHierarchyMerge(const std::vector<fs::path>& files) {
    MergeStats stats;
    std::vector<std::shared_ptr<BoundedEventQueue>> queues;
    std::vector<std::thread> producers;
    std::vector<std::exception_ptr> producer_errors;

    const auto start_time = std::chrono::steady_clock::now();
    startProducerThreads(files, queues, producers, producer_errors);

    std::unique_ptr<EventStream> stream = buildHierarchyStream(queues, 0, queues.size());

    MarketDataEvent event;
    while (stream->next(event)) {
        updateMergeStats(stats, event);
    }

    joinProducerThreads(producers, producer_errors);

    const auto end_time = std::chrono::steady_clock::now();
    const std::chrono::duration<double> elapsed = end_time - start_time;

    return {stats, elapsed.count()};
}

int runFlatMergerTask(const std::string& folder_path) {
    const std::vector<fs::path> files = findMarketDataFiles(folder_path);

    if (files.empty()) {
        std::cerr << "Error: no .mbo.json files found in folder: " << folder_path << "\n";
        return 1;
    }

    const MergeResult result = runFlatMerge(files);
    printMergeResult("Flat merger result:", folder_path, files.size(), result.stats, result.elapsed_seconds);
    return 0;
}

int runHierarchyMergerTask(const std::string& folder_path) {
    const std::vector<fs::path> files = findMarketDataFiles(folder_path);

    if (files.empty()) {
        std::cerr << "Error: no .mbo.json files found in folder: " << folder_path << "\n";
        return 1;
    }

    const MergeResult result = runHierarchyMerge(files);
    printMergeResult("Hierarchy merger result:", folder_path, files.size(), result.stats, result.elapsed_seconds);
    return 0;
}
