//! Fingerprints the Postgres schema setup source so a restart of the same
//! build can skip it (see `apply_schema_with_retry` in pgdb.rs).

use std::collections::hash_map::DefaultHasher;
use std::env;
use std::fs;
use std::hash::Hasher;
use std::path::PathBuf;

const SCHEMA_SOURCES: &[&str] = &[
    "src/pgdb.rs",
    "src/share_partitions.rs",
    "sql/share_read_counts.sql",
    "sql/share_read_minutes.sql",
];

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("manifest dir"));
    let mut hasher = DefaultHasher::new();
    for source in SCHEMA_SOURCES {
        println!("cargo:rerun-if-changed={source}");
        let bytes = fs::read(manifest_dir.join(source))
            .unwrap_or_else(|err| panic!("read schema source {source}: {err}"));
        hasher.write(source.as_bytes());
        hasher.write_usize(bytes.len());
        hasher.write(&bytes);
    }
    println!(
        "cargo:rustc-env=POOL_SCHEMA_FINGERPRINT={:016x}",
        hasher.finish()
    );
}
