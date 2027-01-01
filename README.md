# ferrum-lsm

Crash-safe Log-Structured Merge-Tree (LSM-Tree) key-value storage engine in Rust.

## Architecture

Writes mutations to a CRC32-checked write-ahead log (WAL) before updating an in-memory MemTable, flushes sorted immutable SSTables with sparse indexes and Bloom filters, and merges levels in background compaction using `parking_lot::RwLock`.

## Usage

Run the CLI benchmark:
```bash
cargo run --release -- benchmark --keys 100000 --val-size 256
```

## License

MIT License. Maintained by [0xlazorr](https://github.com/0xlazorr).
