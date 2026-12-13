use std::{env, fs, io, path::PathBuf};

fn main() -> io::Result<()> {
    let prebuilt = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap()).join("prebuilt");
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    println!("cargo:rerun-if-changed={}", prebuilt.display());

    let mut source = String::from("const LIBRARIES: &[(&str, &[u8])] = &[\n");
    match fs::read_to_string(prebuilt.join("runtime-dependencies.txt")) {
        Ok(manifest) => {
            let filenames: Vec<_> = manifest.lines().collect();
            // Preserve std-first order, with exactly one parser and one Rust standard library.
            if filenames.len() != 2 || filenames[0].eq_ignore_ascii_case(filenames[1]) {
                return Err(io::Error::other(
                    "expected two distinct runtime dependencies",
                ));
            }
            for filename in filenames {
                if !filename
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                    || !filename.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
                {
                    return Err(io::Error::other(format!(
                        "invalid runtime dependency name: {filename:?}"
                    )));
                }
                let raw = prebuilt.join(filename);
                let compressed = prebuilt.join(format!("{filename}.zst"));
                let path = if raw.is_file() {
                    raw
                } else {
                    let path = out.join(filename);
                    zstd::stream::copy_decode(
                        fs::File::open(compressed)?,
                        fs::File::create(&path)?,
                    )?;
                    path
                };
                let path = path
                    .to_str()
                    .ok_or_else(|| io::Error::other("non-UTF-8 build output path"))?;
                source.push_str(&format!("    ({filename:?}, include_bytes!({path:?})),\n"));
            }
        }
        // The development checkout carries its original monolithic runtime.
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if prebuilt.is_dir() {
                for entry in fs::read_dir(&prebuilt)? {
                    let file = entry?.path();
                    if matches!(
                        file.extension().and_then(|ext| ext.to_str()),
                        Some("so" | "dylib" | "dll" | "zst")
                    ) {
                        return Err(io::Error::other(
                            "runtime dependencies are missing their manifest",
                        ));
                    }
                }
            }
        }
        Err(error) => return Err(error),
    }
    source.push_str("];\n");
    fs::write(out.join("libraries.rs"), source)
}
