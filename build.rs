use std::env;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/table_populator.proto");
    println!("cargo:rerun-if-changed=build.rs");
    unsafe {
        std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path().unwrap());
    }
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    // Note: tonic-prost-build 0.14 (prost-build) automatically passes `--include_source_info`
    // to protoc, so table_populator_descriptor.bin preserves proto doc comments for reflection.
    tonic_prost_build::configure()
        .file_descriptor_set_path(out_dir.join("table_populator_descriptor.bin"))
        .compile_protos(&["proto/table_populator.proto"], &["proto"])?;
    Ok(())
}
