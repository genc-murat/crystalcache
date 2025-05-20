# CrystalCache

## Description
A high-performance, in-memory data structure server built with Go. This project provides a caching solution similar to Redis, offering a wide array of data structures and advanced features. It uses the RESP protocol for client communication.

## Features
*   **Core Caching:** High-performance in-memory key-value store.
*   **Rich Data Structures:**
    *   Strings
    *   Hashes
    *   Sets
    *   Sorted Sets (ZSet) - with lexicographical and score-based operations.
    *   Bitmaps - supporting bitwise operations, counting, and field manipulations.
    *   HyperLogLog - for cardinality estimation.
    *   Bloom Filter - for probabilistic set membership.
    *   Cuckoo Filter - alternative to Bloom filters.
    *   Count-Min Sketch (CMS) - for frequency estimation of events in a stream.
    *   Top-K - to find most frequent items.
    *   T-Digest - for estimating quantiles.
    *   Geospatial Indexes - for storing and querying location-based data.
    *   Time Series Data - for handling time-stamped data.
    *   Suggestions - for implementing autocomplete or suggestion features.
*   **Persistence:**
    *   AOF (Append-Only File) persistence to disk.
*   **Protocol:**
    *   RESP (REdis Serialization Protocol) for client-server communication.
*   **Configuration:**
    *   Flexible configuration via YAML files.
*   **Clustering & Replication:**
    *   Support for clustering and data replication (details may need further documentation).
*   **Transactions:**
    *   Basic transaction support (MULTI/EXEC style).
*   **Pipelining:**
    *   Command pipelining for improved performance.
*   **Memory Management:**
    *   Connection pooling and memory usage monitoring.
*   **Advanced Cache Types:**
    *   Includes specialized caching algorithms like CrystalCache.
*   **Extensibility:**
    *   Modular design allowing for potential extensions.

## Getting Started

### Prerequisites
- Go (version 1.23.4 or higher)
- Git

### Installation
1. Clone the repository:
   ```bash
   git clone https://github.com/genc-murat/crystalcache.git
   cd crystalcache
   ```
2. Build the server:
   ```bash
   go build ./cmd/server/main.go -o crystalcache_server
   ```

### Running the Server
To start the server with the default development configuration:
```bash
./crystalcache_server --config config/development.yml
```
*Note: The server, as configured in `cmd/server/main.go`, loads the configuration named "development" which is then used to find `config/development.yml`. Ensure this file exists in a `config` directory relative to where `crystalcache_server` is executed, or adjust the path/logic as needed if you modify the configuration loading.*

## Configuration
The server can be configured using a YAML file (e.g., `config/development.yml`). The `cmd/server/main.go` file shows that configuration for server, cache, storage (AOF), pprof, metrics, and connection pool are loaded.
Key configuration areas typically include:
- Server: `host`, `port`, `maxConnections`, `readTimeout`, `writeTimeout`, `idleTimeout`
- Cache: `defragInterval`, `defragThreshold`
- Storage (AOF): `path`, `syncInterval`
- Pprof (profiling): `enabled`, `port`
- Metrics: `enabled`, `port`, `path`
- Pool (connection pool): `initialSize`, `maxSize`, `readTimeout`, `writeTimeout`, `idleTimeout`, `retryAttempts`, `retryDelay`

## Commands / Interacting with the Server
This server communicates using the RESP protocol. You can interact with it using any Redis-compatible client (e.g., `redis-cli`, Go Redis libraries, etc.).
The `internal/handlers/registry.go` file provides a comprehensive list of all supported commands and the handlers they map to. For commands related to specific data structures, refer to standard Redis documentation as a general guide for compatible operations, as this server aims for Redis compatibility.

## Contributing
Contributions are welcome! Please follow these general guidelines:
1. Fork the repository.
2. Create a new branch for your feature or bug fix.
3. Make your changes, including tests if applicable.
4. Ensure tests pass.
5. Submit a pull request.

## License
This project is licensed under the terms of the [LICENSE](LICENSE) file.
