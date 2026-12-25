#[cfg(unix)]
mod unix {
    use serde_json::Value;
    use std::fs::{self, DirBuilder};
    use std::io::{ErrorKind, Read};
    use std::os::unix::fs::{DirBuilderExt, symlink};
    use std::path::{Path, PathBuf};
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    const PAYLOAD: &str = "payload.v1.seg";
    const INDEX: &str = "index.v1.redb";
    const CONTENT: &[u8] = b"fixture";

    // A manifest is input data. Only execute the known, read-only guard, even
    // when Helm output changes. A changed script must be reviewed before this
    // allowlist is updated. The process still receives the rendered script.
    const SCRIPT: &str = r#"for name in payload.v1.seg index.v1.redb; do
  file="$1/$name"
  if [ -L "$file" ] || [ ! -f "$file" ] || [ ! -r "$file" ]; then
    printf 'Expected readable regular store file at %s. Verify the bound volume before retrying.\n' "$file" >&2
    exit 1
  fi
done
if [ ! -s "$1/index.v1.redb" ]; then
  printf 'Expected a nonempty index.v1.redb. Verify the store was restored as a pair.\n' >&2
  exit 1
fi"#;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Result<Self, String> {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let parent = std::env::temp_dir();
            for _ in 0..32 {
                let path = parent.join(format!(
                    "forge-helm-guard-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed),
                ));
                match DirBuilder::new().mode(0o700).create(&path) {
                    Ok(()) => return Ok(Self(path)),
                    Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                    Err(error) => return Err(format!("create guard fixture root: {error}")),
                }
            }
            Err("could not allocate a private guard fixture root".into())
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn script(guard: &Value) -> Result<&str, String> {
        let command = guard["command"].as_array().map(Vec::as_slice);
        let args = guard["args"].as_array().map(Vec::as_slice);
        match (command, args) {
            (Some([shell, flags]), Some([body, name, path]))
                if shell.as_str() == Some("/bin/sh")
                    && flags.as_str() == Some("-ec")
                    && name.as_str() == Some("forge-store-check")
                    && path.as_str() == Some("/data") =>
            {
                match body.as_str() {
                    Some(text) if text == SCRIPT || text.strip_suffix('\n') == Some(SCRIPT) => {
                        Ok(text)
                    }
                    _ => Err("unrecognized strict-reopen init script".into()),
                }
            }
            _ => Err("expected the rendered strict-reopen init command and arguments".into()),
        }
    }

    fn fixture(root: &Path, state: &str) -> Result<PathBuf, String> {
        let store = root.join(state);
        let payload = store.join(PAYLOAD);
        let index = store.join(INDEX);
        let create = || -> Result<(), String> {
            fs::create_dir(&store).map_err(|e| e.to_string())?;
            if state != "empty" {
                fs::write(&payload, []).map_err(|e| e.to_string())?;
            }
            match state {
                "directory" => fs::create_dir(index),
                "symlink" => {
                    // A nonempty target makes a missing symlink check observable.
                    fs::write(&payload, CONTENT).and_then(|()| symlink(PAYLOAD, index))
                }
                "empty-index" => fs::write(index, []),
                "complete" => fs::write(index, CONTENT),
                _ => Ok(()),
            }
            .map_err(|e| e.to_string())
        };
        create().map_err(|e| format!("create {state} guard fixture: {e}"))?;
        Ok(store)
    }

    fn run(body: &str, store: &Path) -> Result<(Option<i32>, String), String> {
        let mut child = Command::new("/bin/sh")
            .args(["-ec", body, "forge-store-check", "."])
            .current_dir(store)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("start strict-reopen init command: {e}"))?;
        let deadline = Instant::now() + Duration::from_secs(5);
        let status = loop {
            let error = match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Ok(None) => "strict-reopen init command timed out".into(),
                Err(e) => format!("wait for strict-reopen init command: {e}"),
            };
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        };
        // The allowlisted builtins emit at most one line and cannot leave
        // descendants holding this pipe. Use a fixed capture ceiling anyway.
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .ok_or("missing strict-reopen stderr pipe")?
            .take(4097)
            .read_to_string(&mut stderr)
            .map_err(|e| format!("read strict-reopen stderr: {e}"))?;
        if stderr.len() > 4096 {
            return Err("strict-reopen stderr exceeds 4096 bytes".into());
        }
        Ok((status.code(), stderr))
    }

    pub(super) fn verify(guard: &Value) -> Result<(), String> {
        let body = script(guard)?;
        let root = Scratch::new()?;
        for (state, missing) in [
            ("empty", Some(PAYLOAD)),
            ("partial", Some(INDEX)),
            ("directory", Some(INDEX)),
            ("symlink", Some(INDEX)),
            ("empty-index", Some(INDEX)),
            ("complete", None),
        ] {
            let store = fixture(&root.0, state)?;
            let (code, stderr) = run(body, &store).map_err(|e| format!("{state}: {e}"))?;
            match missing {
                Some(file) if code == Some(1) && stderr.contains(file) => {}
                None if code == Some(0) => {
                    if fs::read(store.join(PAYLOAD)).map_err(|e| e.to_string())? != b""
                        || fs::read(store.join(INDEX)).map_err(|e| e.to_string())? != CONTENT
                    {
                        return Err("strict-reopen guard changed the complete store".into());
                    }
                }
                _ => return Err(format!("{state}: guard exit {code:?}, stderr {stderr:?}")),
            }
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use serde_json::json;

        fn guard() -> Value {
            json!({"command": ["/bin/sh", "-ec"],
                   "args": [format!("{SCRIPT}\n"), "forge-store-check", "/data"]})
        }

        #[test]
        fn exercises_all_disposable_store_states() {
            verify(&guard()).unwrap();
        }

        #[test]
        fn rejects_unrecognized_code_and_mistyped_arguments() {
            let mut unexpected = guard();
            unexpected["args"][0] = json!(format!("{SCRIPT}\nprintf 'unexpected'\n"));
            assert_eq!(
                verify(&unexpected).unwrap_err(),
                "unrecognized strict-reopen init script"
            );
            let mut mistyped = guard();
            mistyped["args"][2] = json!(42);
            assert!(verify(&mistyped).is_err());
        }
    }
}

pub(super) fn verify(guard: &serde_json::Value) -> Result<(), String> {
    #[cfg(unix)]
    return unix::verify(guard);
    #[cfg(not(unix))]
    {
        let _ = guard;
        Err("strict-reopen init execution requires Unix".into())
    }
}
