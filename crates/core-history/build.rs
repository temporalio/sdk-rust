use std::{env, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let descriptor = env::var("DEP_TEMPORALIO_PROTOS_DESCRIPTOR_PATH")?;
    println!("cargo:rerun-if-env-changed=DEP_TEMPORALIO_PROTOS_DESCRIPTOR_PATH");
    println!("cargo:rerun-if-changed={descriptor}");
    fs::copy(
        descriptor,
        PathBuf::from(env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?)
            .join("history-descriptors.bin"),
    )?;
    Ok(())
}
