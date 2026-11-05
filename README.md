# ferrum-lsm ⚡🦀

A high-performance, crash-resilient **Log-Structured Merge-Tree (LSM-Tree)** key-value storage engine engineered in **Rust**.

Designed for high-throughput write-intensive workloads, featuring an immutable SSTable architecture, Write-Ahead Logging (WAL) with CRC32 integrity verification, memory-efficient Bloom filters, and background leveled compaction.

---

## 🏛️ Architectural Overview

```text
[Writes: put / delete]
         │
         ├──► [ Write-Ahead Log (WAL) ] ── (Append-only disk persistence)
         │
         ▼
[ In-Memory MemTable (BTreeMap / SkipList) ]
         │ (Threshold flush: size >= memtable_limit)
         ▼
[ Immutable SSTable Level 0 ] ──► [ Sparse Index Block ] + [ Bloom Filter ]
         │
         ▼ (Background Compaction)
[ Leveled SSTables (Level 1..N) ] ── (Sorted, Deduplicated, Tombstones pruned)
```

---

## 🌟 Key Features

- **Write-Ahead Logging (WAL)**: Every mutation is logged with a CRC32 checksum before hitting memory, providing zero data loss on unexpected power cuts.
- **Sparse Block Indexing**: SSTables use chunked data blocks coupled with an in-memory sparse key index, minimizing disk seeks during reads.
- **Fast Probabilistic Bloom Filtering**: Eliminates unnecessary disk I/O on cache-miss lookups with a scalable bit-vector filter.
- **Leveled Compaction Worker**: Merges overlapping SSTable key ranges, purges deleted entries (tombstones), and reduces read amplification.
- **Thread-Safe Architecture**: Fine-grained concurrency using `parking_lot::RwLock`, allowing concurrent reader threads without stalling writes.

---

## 📂 Project Structure

```text
ferrum-lsm/
├── Cargo.toml             # Rust package manifest
├── src/
│   ├── lib.rs             # Public API surface
│   ├── wal.rs             # Write-Ahead Log writer & crash recovery parser
│   ├── memtable.rs        # In-memory mutable and immutable table buffer
│   ├── bloom.rs           # Fast bit-vector Bloom filter implementation
│   ├── sstable.rs         # Disk table layout, sparse index & binary search
│   ├── compaction.rs      # Merging iterator and level compaction engine
│   ├── engine.rs          # FerrumDB core facade (get, put, delete, scan)
│   └── main.rs            # Interactive CLI & benchmark simulator
└── README.md
```

---

## 🚀 Quickstart & Usage

### 1. Embedded Engine in Rust
```rust
use ferrum_lsm::{FerrumDB, Config};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config {
        data_dir: "./data_db".into(),
        memtable_limit: 4 * 1024 * 1024, // 4MB
        bloom_false_positive_rate: 0.01,
    };

    let db = FerrumDB::open(config)?;

    // Put key-value pairs
    db.put(b"user:1001", b"{\"name\": \"Alice\", \"role\": \"Engineer\"}")?;

    // Read back
    if let Some(val) = db.get(b"user:1001")? {
        println!("Retrieved: {}", String::from_utf8_lossy(&val));
    }

    // Delete (writes tombstone marker)
    db.delete(b"user:1001")?;

    Ok(())
}
```

### 2. Run CLI Benchmark
```bash
cargo run --release -- benchmark --keys 100000 --val-size 256
```

---

## 📜 License
MIT License • Engineered by [Lazarus Ebi](https://github.com/0xlazorr)
