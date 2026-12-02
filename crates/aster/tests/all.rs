//! Integration tests of `nt-dex-aster`, built as one test binary.
//!
//! Each file in `tests/` is a module of this crate (`autotests = false` in the manifest), so
//! Nautilus is linked into one test executable instead of one per file. A new test file needs a
//! `mod` line here; `every_test_file_is_declared` fails until it has one. Run one file's tests
//! with `cargo test -p nt-dex-aster --test integration <file>::`.

mod fixtures;
mod live_client;
mod reference_prices;
mod replay;

#[test]
fn every_test_file_is_declared() -> std::io::Result<()> {
    let source = include_str!("all.rs");
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let stem = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or_default();
        if path.extension().is_some_and(|ext| ext == "rs") && stem != "all" {
            assert!(
                source.contains(&format!("\nmod {stem};\n")),
                "tests/{stem}.rs is not declared in tests/all.rs"
            );
        }
    }
    Ok(())
}
