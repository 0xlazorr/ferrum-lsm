use std::time::Instant;

use clap::{Parser, Subcommand};
use ferrum_lsm::{Config, FerrumDB, MAX_VALUE_SIZE};

#[derive(Parser)]
#[command(author = "Lazarus Ebi", version = "0.1.0", about = "Ferrum LSM-Tree Engine CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Put { key: String, value: String },
    Get { key: String },
    Delete { key: String },
    Benchmark {
        #[arg(short, long, default_value_t = 25_000)]
        keys: usize,
        #[arg(short, long, default_value_t = 128)]
        val_size: usize,
    },
}

fn ops_per_sec(ops: usize, secs: f64) -> f64 {
    if ops == 0 || secs <= 0.0 || !secs.is_finite() {
        0.0
    } else {
        ops as f64 / secs
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let config = Config::default();
    let db = FerrumDB::open(config)?;

    match cli.command {
        Commands::Put { key, value } => {
            db.put(key.as_bytes(), value.as_bytes())?;
            println!("✅ Stored key '{}' ({} bytes)", key, value.len());
        }
        Commands::Get { key } => match db.get(key.as_bytes())? {
            Some(v) => println!("🔍 Found [{}]: {}", key, String::from_utf8_lossy(&v)),
            None => println!("❌ Key '{}' not found", key),
        },
        Commands::Delete { key } => {
            db.delete(key.as_bytes())?;
            println!("🗑️ Deleted key: {}", key);
        }
        Commands::Benchmark { keys, val_size } => {
            if val_size > MAX_VALUE_SIZE {
                return Err(format!(
                    "val_size ({}) exceeds maximum allowed value size ({})",
                    val_size, MAX_VALUE_SIZE
                )
                .into());
            }
            println!(
                "🚀 Running Ferrum LSM Benchmark ({} keys, {} bytes)...",
                keys, val_size
            );
            let val = vec![0x33u8; val_size];
            let start = Instant::now();

            for i in 0..keys {
                let key = format!("bench:key:{:08}", i);
                db.put(key.as_bytes(), &val)?;
            }
            let write_elapsed = start.elapsed();
            println!(
                "⚡ Writes complete: {:.2} ops/sec",
                ops_per_sec(keys, write_elapsed.as_secs_f64())
            );

            let read_start = Instant::now();
            let mut found = 0usize;
            for i in 0..keys {
                let key = format!("bench:key:{:08}", i);
                if db.get(key.as_bytes())?.as_deref() == Some(val.as_slice()) {
                    found += 1;
                }
            }
            let read_elapsed = read_start.elapsed();
            println!(
                "📖 Reads complete: {} verified ({:.2} ops/sec)",
                found,
                ops_per_sec(keys, read_elapsed.as_secs_f64())
            );
        }
    }
    Ok(())
}
