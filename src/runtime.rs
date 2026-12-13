//! Velr runtime loader and process-wide API singleton.
//!
//! This module is responsible for:
//! - Selecting the correct *bundled* Velr runtime dynamic library for the current target.
//! - Materializing the library and its dependencies to a stable on-disk cache location.
//! - Dynamically loading the library and resolving ABI symbols into an [`Api`] handle.
//! - Exposing a process-wide singleton [`Runtime`] via [`runtime()`].
//!
//! ## Environment variables
//!
//! - `VELR_RUNTIME_PATH` *(optional)*: development escape hatch. If set, Velr will load the runtime
//!   dynamic library directly from this path instead of using the bundled runtime.
//! - `VELR_CACHE_DIR` *(optional)*: overrides the base directory used to cache the materialized
//!   runtime library.
//!
//! ## Caching behavior
//!
//! Bundled runtimes with dependencies are written together in a content-addressed cache
//! directory. The libraries keep their original names so native loaders can resolve their
//! imports. The cache must be writable and support file locks. Concurrent first connections
//! share one cached runtime copy.
//!
//! ## Initialization semantics
//!
//! The runtime is initialized lazily on first use and stored in a global [`OnceLock`]. If
//! initialization fails, subsequent calls to [`runtime()`] will return the same error (cloned).

use std::{
    env, fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::OnceLock,
};

use blake3::Hasher;
use libloading::Library;

use crate::{api::Api, Error, Result};

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
use velr_runtime_linux_x86_64 as selected_runtime;

#[cfg(all(target_os = "linux", target_arch = "aarch64", target_env = "gnu"))]
use velr_runtime_linux_aarch64 as selected_runtime;

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use velr_runtime_macos_aarch64 as selected_runtime;

#[cfg(all(target_os = "macos", target_arch = "x86_64"))]
use velr_runtime_macos_x86_64 as selected_runtime;

#[cfg(all(target_os = "windows", target_arch = "x86_64", target_env = "msvc"))]
use velr_runtime_windows_x86_64 as selected_runtime;

#[cfg(not(any(
    all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"),
    all(target_os = "linux", target_arch = "aarch64", target_env = "gnu"),
    all(
        target_os = "macos",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "windows", target_arch = "x86_64", target_env = "msvc"),
)))]
compile_error!("No bundled Velr runtime for this target.");

/// Process-wide singleton storage for the runtime.
///
/// Note that this stores `Result<Runtime>` rather than `Runtime`, which means a failed initialization
/// is also cached and will be returned on subsequent calls to [`runtime()`].
static RUNTIME: OnceLock<Result<Runtime>> = OnceLock::new();

/// Loaded Velr runtime and resolved ABI API.
///
/// A [`Runtime`] instance owns the loaded dynamic library to ensure it remains alive for the
/// lifetime of the process. The [`Api`] is resolved from that library and is expected to remain
/// valid as long as the library remains loaded.
///
/// - `_lib` is intentionally kept to extend the lifetime of the loaded dynamic library.
/// - `api` provides access to the runtime's resolved ABI symbols.
/// - `_path` records the filesystem location of the loaded runtime library (either cached bundled
///   bytes or a user-provided path via `VELR_RUNTIME_PATH`).
pub struct Runtime {
    /// Keep the library alive for the lifetime of the process.
    _lib: Library,
    /// ABI entrypoints resolved from the loaded runtime library.
    pub api: Api,
    /// Filesystem path from which the runtime library was loaded.
    _path: PathBuf,
}

/// Get the process-wide Velr runtime singleton.
///
/// The runtime is lazily initialized on first call. If initialization fails, the error is cached
/// and later returned by subsequent calls.
///
/// # Errors
///
/// Returns an [`Error`] if:
/// - The runtime cannot be selected for the current target.
/// - The runtime cannot be written to the cache directory.
/// - The cache filesystem cannot lock the runtime cache for writing.
/// - The dynamic library cannot be loaded.
/// - The required ABI symbols cannot be resolved into an [`Api`].
pub fn runtime() -> Result<&'static Runtime> {
    match RUNTIME.get_or_init(Runtime::init) {
        Ok(rt) => Ok(rt),
        Err(e) => Err(e.clone()),
    }
}

impl Runtime {
    /// Initialize a [`Runtime`] by selecting a runtime library and loading it.
    ///
    /// Selection order:
    /// 1. If `VELR_RUNTIME_PATH` is set, load directly from that path (development escape hatch).
    /// 2. Otherwise, select the bundled runtime bytes for the current target, materialize them
    ///    into the cache, and load from that path.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if materialization fails or the runtime cannot be loaded.
    fn init() -> Result<Self> {
        // Optional escape hatch for development:
        // point directly at a runtime file on disk.
        if let Ok(p) = env::var("VELR_RUNTIME_PATH") {
            let path = PathBuf::from(p);
            return unsafe { Self::load_from_path(path) };
        }

        let (bytes, filename) = selected_runtime::bytes_and_name();
        let dependencies = selected_runtime::dependencies();
        let path = if dependencies.is_empty() {
            materialize(bytes, filename)?
        } else {
            materialize_bundle_in_cache_dir((filename, bytes), dependencies, &runtime_cache_dir()?)?
        };
        unsafe { Self::load_from_path(path) }
    }

    /// Load the runtime dynamic library from `path` and resolve its ABI into an [`Api`].
    ///
    /// # Safety
    ///
    /// This function is `unsafe` because it loads and binds to a dynamic library at runtime.
    /// Callers must ensure:
    /// - `path` points to a valid dynamic library file.
    /// - The library is a compatible Velr runtime for the current process (platform/arch/ABI).
    /// - The library exports the expected Velr ABI symbols required by [`Api::load`].
    ///
    /// Violating these expectations may lead to undefined behavior when calling resolved symbols.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - The library cannot be loaded.
    /// - The Velr ABI symbols cannot be resolved into an [`Api`].
    unsafe fn load_from_path(path: PathBuf) -> Result<Self> {
        #[cfg(not(target_os = "windows"))]
        let lib = Library::new(&path);
        #[cfg(target_os = "windows")]
        let lib = {
            use libloading::os::windows::{
                Library as WindowsLibrary, LOAD_LIBRARY_SEARCH_DEFAULT_DIRS,
                LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR,
            };

            if path.components().count() == 1 && !path.is_file() {
                // Preserve name-only VELR_RUNTIME_PATH overrides resolved by Windows.
                Library::new(&path)
            } else {
                // Resolve companion DLLs next to this DLL without modifying the process DLL
                // search path. DLL_LOAD_DIR requires an absolute path.
                let absolute = std::path::absolute(&path).map_err(|e| {
                    Error::with_source(
                        -1,
                        format!(
                            "Failed to resolve Velr runtime path '{}': {e}",
                            path.display()
                        ),
                        e,
                    )
                })?;
                WindowsLibrary::load_with_flags(
                    absolute,
                    LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_DEFAULT_DIRS,
                )
                .map(Library::from)
            }
        };
        let lib = lib.map_err(|e| {
            Error::with_source(
                -1,
                format!("Failed to load Velr runtime '{}': {e}", path.display()),
                e,
            )
        })?;

        let api = Api::load(&lib).map_err(|e| {
            Error::with_source(
                -1,
                format!(
                    "Failed to resolve Velr ABI symbols from '{}': {e}",
                    path.display()
                ),
                e,
            )
        })?;

        Ok(Self {
            _lib: lib,
            api,
            _path: path,
        })
    }
}

/// Write runtime bytes to a stable cache path and return the path.
/// Uses a content hash in the filename (important on Windows: loaded DLLs can’t be overwritten).
pub(crate) fn materialize(bytes: &[u8], filename: &str) -> Result<PathBuf> {
    materialize_in_cache_dir(bytes, filename, &runtime_cache_dir()?)
}

fn materialize_in_cache_dir(bytes: &[u8], filename: &str, cache_dir: &Path) -> Result<PathBuf> {
    let dir = cache_dir.join("velr").join("runtime");
    create_runtime_cache_dir(&dir)?;

    let hash = blake3_hex(bytes);

    let out = dir.join(format!("{hash}-{filename}"));
    if cached_runtime_is_valid(&out, bytes.len() as u64, &hash)? {
        return Ok(out);
    }

    let lock_path = dir.join(format!("{hash}-{filename}.lock"));
    let mut lock = open_runtime_cache_lock(&lock_path)?;
    let _writer = lock.write().map_err(|e| {
        Error::with_source(
            -1,
            format!(
                "Failed to lock runtime cache '{}': {e}",
                lock_path.display()
            ),
            e,
        )
    })?;

    let tmp = dir.join(format!("{hash}-{filename}.materializing.tmp"));
    write_cached_file(bytes, &hash, &out, &tmp)?;
    Ok(out)
}

fn materialize_bundle_in_cache_dir(
    runtime: (&str, &[u8]),
    dependencies: &[(&str, &[u8])],
    cache_dir: &Path,
) -> Result<PathBuf> {
    if dependencies
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case(runtime.0))
    {
        return Err(Error {
            diagnostic: None,
            cause: None,
            code: -1,
            message: format!(
                "A runtime dependency uses the main library name '{}'",
                runtime.0
            ),
        });
    }
    let dir = cache_dir.join("velr").join("runtime");
    let mut bundle_hasher = Hasher::new();
    bundle_hasher.update(b"Velr runtime bundle\0");
    let libraries = dependencies
        .iter()
        .copied()
        .chain(std::iter::once(runtime))
        .map(|(name, bytes)| {
            let hash = blake3_hex(bytes);
            bundle_hasher.update(name.as_bytes());
            bundle_hasher.update(b"\0");
            bundle_hasher.update(hash.as_bytes());
            (name, bytes, hash)
        })
        .collect::<Vec<_>>();
    let bundle_hash = bundle_hasher.finalize().to_hex();
    let bundle = dir.join(bundle_hash.as_str());
    create_runtime_cache_dir(&bundle)?;
    let out = bundle.join(runtime.0);

    // Validate all installed libraries on a warm cache, including both companions.
    let mut complete = true;
    for (name, bytes, hash) in &libraries {
        complete &= cached_runtime_is_valid(&bundle.join(name), bytes.len() as u64, hash)?;
    }
    if complete {
        return Ok(out);
    }

    let lock_path = dir.join(format!("{bundle_hash}.lock"));
    let mut lock = open_runtime_cache_lock(&lock_path)?;
    let _writer = lock.write().map_err(|e| {
        Error::with_source(
            -1,
            format!("Failed to lock runtime cache '{}': {e}", dir.display()),
            e,
        )
    })?;

    // Publish dependencies in order and the runtime last. One lock protects the entire pair,
    // and a process may only load the library once all its imports have been materialized.
    for (name, bytes, hash) in libraries {
        let path = bundle.join(name);
        let tmp = bundle.join(format!("{name}.materializing.tmp"));
        write_cached_file(bytes, &hash, &path, &tmp)?;
    }
    Ok(out)
}

fn create_runtime_cache_dir(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir).map_err(|e| {
        Error::with_source(
            -1,
            format!(
                "Failed to create runtime cache dir '{}': {e}",
                dir.display()
            ),
            e,
        )
    })
}

fn open_runtime_cache_lock(path: &Path) -> Result<fd_lock::RwLock<fs::File>> {
    // Keep this inode in place so every process locks the same file, including waiters.
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map(fd_lock::RwLock::new)
        .map_err(|e| {
            Error::with_source(
                -1,
                format!(
                    "Failed to open runtime cache lock '{}': {e}",
                    path.display()
                ),
                e,
            )
        })
}

fn write_cached_file(bytes: &[u8], hash: &str, out: &Path, tmp: &Path) -> Result<()> {
    // Recheck after acquiring the lock because another process may have published this file.
    if cached_runtime_is_valid(out, bytes.len() as u64, hash)? {
        return Ok(());
    }
    remove_invalid_cached_runtime(out, bytes.len() as u64, hash)?;

    // The stable temporary name is private to writers holding this hash's OS
    // lock. A process that exits mid-write releases its lock automatically; the
    // next writer can remove that interrupted copy before starting another one.
    match fs::remove_file(tmp) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(Error::with_source(
                -1,
                format!(
                    "Failed to remove interrupted runtime copy '{}': {e}",
                    tmp.display()
                ),
                e,
            ));
        }
    }
    let _temporary = MaterializeTempFile(tmp);
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(tmp)
            .map_err(|e| {
                Error::with_source(-1, format!("Failed to create '{}': {e}", tmp.display()), e)
            })?;
        f.write_all(bytes).map_err(|e| {
            Error::with_source(-1, format!("Failed to write '{}': {e}", tmp.display()), e)
        })?;
        f.sync_all().map_err(|e| {
            Error::with_source(-1, format!("Failed to sync '{}': {e}", tmp.display()), e)
        })?;
    }

    if cached_runtime_is_valid(out, bytes.len() as u64, hash)? {
        return Ok(());
    }

    match fs::rename(tmp, out) {
        Ok(()) => {
            if cached_runtime_is_valid(out, bytes.len() as u64, hash)? {
                Ok(())
            } else {
                Err(Error {
                    diagnostic: None,
                    cause: None,
                    code: -1,
                    message: format!(
                        "Materialized Velr runtime '{}' failed content verification",
                        out.display()
                    ),
                })
            }
        }
        Err(rename_error) => {
            if cached_runtime_is_valid(out, bytes.len() as u64, hash)? {
                Ok(())
            } else {
                Err(Error::with_source(
                    -1,
                    format!(
                        "Failed to rename '{}' -> '{}': {rename_error}",
                        tmp.display(),
                        out.display()
                    ),
                    rename_error,
                ))
            }
        }
    }
}

struct MaterializeTempFile<'a>(&'a Path);

impl Drop for MaterializeTempFile<'_> {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0);
    }
}

fn blake3_hex(bytes: &[u8]) -> String {
    let mut h = Hasher::new();
    h.update(bytes);
    h.finalize().to_hex().to_string()
}

fn remove_invalid_cached_runtime(
    path: &Path,
    expected_len: u64,
    expected_hash: &str,
) -> Result<()> {
    if !path.exists() || cached_runtime_is_valid(path, expected_len, expected_hash)? {
        return Ok(());
    }

    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::with_source(
            -1,
            format!(
                "Failed to remove invalid cached Velr runtime '{}': {e}",
                path.display()
            ),
            e,
        )),
    }
}

fn cached_runtime_is_valid(path: &Path, expected_len: u64, expected_hash: &str) -> Result<bool> {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => {
            return Err(Error::with_source(
                -1,
                format!(
                    "Failed to inspect cached Velr runtime '{}': {e}",
                    path.display()
                ),
                e,
            ))
        }
    };

    if !metadata.is_file() || metadata.len() != expected_len {
        return Ok(false);
    }

    let mut file = match fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => {
            return Err(Error::with_source(
                -1,
                format!(
                    "Failed to open cached Velr runtime '{}': {e}",
                    path.display()
                ),
                e,
            ));
        }
    };
    let mut hasher = Hasher::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).map_err(|e| {
            Error::with_source(
                -1,
                format!(
                    "Failed to read cached Velr runtime '{}': {e}",
                    path.display()
                ),
                e,
            )
        })?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }

    Ok(hasher.finalize().to_hex().as_str() == expected_hash)
}

/// Determine the base directory used for caching the materialized runtime.
///
/// Selection order:
/// 1. `VELR_CACHE_DIR` if set.
/// 2. Platform-specific defaults:
///    - Windows: `LOCALAPPDATA`, else `TEMP`
///    - macOS: `$HOME/Library/Caches`
///    - Linux / fallback: `XDG_CACHE_HOME`, else `$HOME/.cache`
/// 3. Final fallback: [`env::temp_dir`]
///
/// # Errors
///
/// This function returns `Ok(...)` in all branches. It uses a fall-through strategy that
/// ends with [`env::temp_dir`]. The [`Result`] return type allows future expansion where failures
/// may be surfaced explicitly.
fn runtime_cache_dir() -> Result<PathBuf> {
    // Optional override
    if let Ok(d) = env::var("VELR_CACHE_DIR") {
        return Ok(PathBuf::from(d));
    }

    // Windows
    #[cfg(target_os = "windows")]
    {
        if let Ok(d) = env::var("LOCALAPPDATA") {
            return Ok(PathBuf::from(d));
        }
        if let Ok(d) = env::var("TEMP") {
            return Ok(PathBuf::from(d));
        }
    }

    // macOS
    #[cfg(target_os = "macos")]
    {
        if let Ok(home) = env::var("HOME") {
            return Ok(PathBuf::from(home).join("Library").join("Caches"));
        }
    }

    // Linux + fallback (XDG)
    if let Ok(xdg) = env::var("XDG_CACHE_HOME") {
        return Ok(PathBuf::from(xdg));
    }
    if let Ok(home) = env::var("HOME") {
        return Ok(PathBuf::from(home).join(".cache"));
    }

    Ok(env::temp_dir())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        process,
        sync::{mpsc, Arc, Barrier},
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    fn temp_cache_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        env::temp_dir().join(format!("velr-runtime-{name}-{}-{nanos}", process::id()))
    }

    #[test]
    fn materialize_replaces_invalid_cached_runtime() {
        let cache_dir = temp_cache_dir("invalid-cache");
        let bytes = b"runtime bytes";
        let filename = "libvelrc-test";

        let path = materialize_in_cache_dir(bytes, filename, &cache_dir).expect("materialize");
        fs::write(&path, b"corrupt").expect("corrupt cached runtime");

        let repaired = materialize_in_cache_dir(bytes, filename, &cache_dir).expect("repair");
        assert_eq!(repaired, path);
        assert_eq!(fs::read(&repaired).expect("read repaired runtime"), bytes);

        let _ = fs::remove_dir_all(cache_dir);
    }

    #[test]
    fn materialize_bundle_repairs_a_dependency_and_keeps_other_bundles() {
        let cache_dir = temp_cache_dir("bundle-repair");
        let primary = ("velrc.test", &b"runtime bytes"[..]);
        let libraries = [
            ("std.test", &b"standard library"[..]),
            ("parser.test", &b"parser bytes"[..]),
        ];

        let path = materialize_bundle_in_cache_dir(primary, &libraries, &cache_dir)
            .expect("materialize bundle");
        let dir = path.parent().expect("bundle directory");
        let parser = dir.join("parser.test");
        fs::write(&parser, b"other bytes!").expect("corrupt cached parser with the same length");

        assert_eq!(
            materialize_bundle_in_cache_dir(primary, &libraries, &cache_dir)
                .expect("repair bundle"),
            path,
        );
        assert_eq!(fs::read(&path).expect("read main library"), primary.1);
        assert_eq!(
            fs::read(dir.join("std.test")).expect("read standard library"),
            libraries[0].1,
        );
        assert_eq!(
            fs::read(&parser).expect("read repaired parser"),
            libraries[1].1
        );

        let updated = [libraries[0], ("parser.test", &b"different parser"[..])];
        let other_path = materialize_bundle_in_cache_dir(primary, &updated, &cache_dir)
            .expect("materialize a different bundle");
        assert_ne!(other_path.parent(), path.parent());
        assert_eq!(
            fs::read(&parser).expect("read original parser"),
            libraries[1].1
        );
        assert_eq!(
            fs::read(other_path.with_file_name("parser.test")).expect("read new parser"),
            updated[1].1,
        );

        let _ = fs::remove_dir_all(cache_dir);
    }

    #[test]
    fn materialize_parallel_cold_cache_publishes_valid_runtime() {
        let cache_dir = temp_cache_dir("parallel-cold-cache");
        let bytes = Arc::new(vec![42_u8; 8 * 1024 * 1024]);
        let filename = "libvelrc-test";
        let start = Arc::new(Barrier::new(33));

        let handles = (0..32)
            .map(|_| {
                let cache_dir = cache_dir.clone();
                let bytes = bytes.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    materialize_in_cache_dir(&bytes, filename, &cache_dir)
                })
            })
            .collect::<Vec<_>>();

        start.wait();
        let runtime_dir = cache_dir.join("velr").join("runtime");
        while handles.iter().any(|handle| !handle.is_finished()) {
            let copies = fs::read_dir(&runtime_dir)
                .into_iter()
                .flatten()
                .filter_map(|entry| entry.ok())
                .filter(|entry| entry.path().extension().map_or(false, |ext| ext == "tmp"))
                .count();
            assert!(copies <= 1, "concurrent full-size runtime copies: {copies}");
            std::thread::yield_now();
        }
        let mut paths = Vec::new();
        for handle in handles {
            paths.push(
                handle
                    .join()
                    .expect("thread panicked")
                    .expect("materialize"),
            );
        }

        for path in &paths {
            assert_eq!(path, &paths[0]);
        }
        assert_eq!(fs::read(&paths[0]).expect("read runtime"), *bytes);

        let tmp_files = fs::read_dir(runtime_dir)
            .expect("read runtime dir")
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.path().extension().map_or(false, |ext| ext == "tmp"))
            .collect::<Vec<_>>();
        assert!(tmp_files.is_empty(), "left temp files: {tmp_files:?}");

        let _ = fs::remove_dir_all(cache_dir);
    }

    #[test]
    fn materialize_waits_for_the_existing_cache_lock() {
        let cache_dir = temp_cache_dir("held-lock");
        let dir = cache_dir.join("velr/runtime");
        fs::create_dir_all(&dir).expect("create cache");
        let bytes = b"runtime bytes";
        let filename = "libvelrc-test";
        let hash = blake3_hex(bytes);
        let lock_path = dir.join(format!("{hash}-{filename}.lock"));
        let lock_file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .expect("open cache lock");
        let mut lock = fd_lock::RwLock::new(lock_file);
        let writer = lock.write().expect("hold cache lock");
        let (started_tx, started_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        let child_cache = cache_dir.clone();
        let child = std::thread::spawn(move || {
            started_tx.send(()).expect("signal start");
            finished_tx
                .send(materialize_in_cache_dir(bytes, filename, &child_cache))
                .expect("signal materialized runtime");
        });
        started_rx.recv().expect("worker starts");
        assert!(matches!(
            finished_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(!dir.join(format!("{hash}-{filename}")).exists());
        assert!(!dir
            .join(format!("{hash}-{filename}.materializing.tmp"))
            .exists());
        drop(writer);
        let path = finished_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("worker acquires released lock")
            .expect("materialize");
        child.join().expect("worker joins");
        assert_eq!(fs::read(path).expect("read runtime"), bytes);
        // Keep the lock inode stable for other processes that may be waiting.
        assert!(lock_path.is_file());
        let _ = fs::remove_dir_all(cache_dir);
    }

    #[test]
    fn materialize_reclaims_a_copy_interrupted_before_publication() {
        let cache_dir = temp_cache_dir("interrupted-copy");
        let dir = cache_dir.join("velr/runtime");
        fs::create_dir_all(&dir).expect("create cache");
        let bytes = b"runtime bytes";
        let filename = "libvelrc-test";
        let hash = blake3_hex(bytes);
        let interrupted = dir.join(format!("{hash}-{filename}.materializing.tmp"));
        fs::write(&interrupted, b"partial").expect("write interrupted copy");
        let path = materialize_in_cache_dir(bytes, filename, &cache_dir).expect("recover cache");
        assert_eq!(fs::read(path).expect("read recovered runtime"), bytes);
        assert!(!interrupted.exists());
        let _ = fs::remove_dir_all(cache_dir);
    }
}
