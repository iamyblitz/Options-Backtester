# Options Backtester

C++ implementation of the data-ingestion task for Databento MBO NDJSON files.

## Build

```bash
cmake -S . -B build
cmake --build build
```

## Run

```bash
# Standard task: one daily file
./build/options_backtester standard <path-to-file.mbo.json>

# Same as above, kept for convenience
./build/options_backtester <path-to-file.mbo.json>

# Hard task: folder with daily files
./build/options_backtester flat <path-to-folder>
./build/options_backtester hierarchy <path-to-folder>
```

Example:

```bash
./build/options_backtester flat XEUR-20260409-HJTR7RCAKT1/XEUR-20260409-HJTR7RCAKT
```

## Implemented

- `MarketDataEvent` model.
- NDJSON line-by-line parsing with vendored `nlohmann/json`.
- Standard single-file ingestion with first/last 10 events and summary.
- Folder discovery for `.mbo.json` files.
- One producer thread per file for reading/parsing.
- Bounded producer queues.
- Flat k-way merge with `std::priority_queue`.
- Hierarchy merge with a binary streaming merge tree.
- Chronological order check.
- Wall-clock time and throughput benchmark.

## Not Implemented

- Dispatcher is implemented by the main execution flow, not as a separate `std::thread`.
- `processMarketDataEvent` prints first/last events only, not every merged event.
- `MarketDataEvent` objects are created in producer threads.

## Structure

```text
src/main.cpp              CLI mode selection
src/MarketDataEvent.*     event model and printing
src/Parsing.*             JSON -> MarketDataEvent
src/FileDiscovery.*       folder file discovery
src/StandardTask.*        standard task
src/MergerTasks.*         flat/hierarchy mergers and producer queues
third_party/nlohmann/     single-header JSON dependency
```

## Benchmark Notes

Options folder baseline before producer threads:

```text
Files: 10
Total events: 7,931,145

Flat:
Order violations: 0
Wall-clock seconds: 560.701
Throughput events/sec: 14145.1

Hierarchy:
Order violations: 0
Wall-clock seconds: 563.472
Throughput events/sec: 14075.5
```

Threaded quick validation on one real daily file:

```text
Total events: 451,031

Flat:
Order violations: 0
Wall-clock seconds: 19.1044
Throughput events/sec: 23608.7

Hierarchy:
Order violations: 0
Wall-clock seconds: 20.2621
Throughput events/sec: 22259.8
```

Full-folder threaded benchmarks should be rerun on the target machine.



