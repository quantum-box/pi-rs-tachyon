use std::{env, fs, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=src/Classifier.swift");
    println!("cargo:rerun-if-env-changed=DEVELOPER_DIR");
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let helper = out.join("classifier");
    if env::var("TARGET").unwrap() == "aarch64-apple-darwin"
        && Command::new("/usr/bin/xcrun")
            .args([
                "--sdk",
                "macosx",
                "swiftc",
                "-target",
                "arm64-apple-macosx26.0",
                "-parse-as-library",
                "-Osize",
                "-module-cache-path",
            ])
            .arg(out.join("swift-cache"))
            .args(["src/Classifier.swift", "-o"])
            .arg(&helper)
            .status()
            .is_ok_and(|status| status.success())
    {
        return;
    }
    println!(
        "cargo:warning=Foundation Models helper unavailable. AI review will request manual approval."
    );
    fs::write(helper, []).unwrap();
}
