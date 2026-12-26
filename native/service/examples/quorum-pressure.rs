//! One fresh, bounded Linux loopback arm of the routed quorum workload.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "support/evidence_json.rs"]
mod evidence_json;
#[cfg(target_os = "linux")]
#[path = "quorum-pressure/launch.rs"]
mod launch;
#[cfg(target_os = "linux")]
#[path = "bazel-evidence/process.rs"]
mod process;

// Keep the shared supervisor's result and test fixture interfaces.
#[cfg(target_os = "linux")]
mod evidence {
    pub(crate) type Result<T> = std::result::Result<T, String>;
}
#[cfg(all(test, target_os = "linux"))]
mod runner {
    use std::path::{Path, PathBuf};

    pub(crate) struct Scratch(PathBuf);

    impl Scratch {
        pub(crate) fn new(parent: &Path) -> std::io::Result<Self> {
            use std::{fs::DirBuilder, os::unix::fs::DirBuilderExt};
            let name = format!(
                "quorum-pressure-test-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            );
            let path = parent.join(name);
            DirBuilder::new().mode(0o700).create(&path)?;
            Ok(Self(path))
        }

        pub(crate) fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match launch::run().await {
        Ok(true) => std::process::ExitCode::SUCCESS,
        Ok(false) => std::process::ExitCode::FAILURE,
        Err(error) => {
            eprintln!("quorum-pressure: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("quorum-pressure requires a disposable Linux environment");
    std::process::ExitCode::FAILURE
}
