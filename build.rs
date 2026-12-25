//! Embeds the mihomo core (gzip-compressed) when CI placed it at
//! `third_party/mihomo.bin.gz` — or `$APS2API_MIHOMO` points at it. Without
//! the asset an empty placeholder is embedded: the binary builds and runs
//! everywhere, the proxy pool then needs an external `mihomo` next to it.
//!
//! The asset is never committed (see .gitignore): every CI job downloads the
//! official release for its own platform.

use std::path::{Path, PathBuf};

fn main() {
    let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR is set by cargo"));
    let dst = out_dir.join("mihomo.bin.gz");
    println!("cargo:rerun-if-env-changed=APS2API_MIHOMO");
    println!("cargo:rerun-if-changed=third_party/mihomo.bin.gz");

    let from = std::env::var_os("APS2API_MIHOMO")
        .map(PathBuf::from)
        .filter(|p| p.is_file())
        .or_else(|| {
            let p = Path::new("third_party/mihomo.bin.gz");
            p.is_file().then(|| p.to_path_buf())
        });
    match from {
        Some(p) => {
            let bytes = std::fs::copy(&p, &dst)
                .unwrap_or_else(|e| panic!("copy {} into OUT_DIR: {e}", p.display()));
            println!(
                "cargo:warning=embedded mihomo core: {} ({bytes} bytes gz)",
                p.display()
            );
        }
        None => {
            std::fs::write(&dst, []).expect("write the empty core placeholder");
        }
    }
}
