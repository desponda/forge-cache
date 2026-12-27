//! One cacheable intermediate and a noncacheable consumer gated as in
//! quorum_pool/deferred.rs. No etcd, shared catalog or guest required.
use super::*;

const FIXTURE: &str = r#"
genrule(
    name = "payload",
    outs = ["payload.bin"],
    cmd = "head -c 8192 /dev/zero > $@",
)
genrule(
    name = "pause",
    outs = ["ready"],
    tags = ["no-cache", "no-sandbox", "local"],
    cmd = """
      gate="$${FORGE_DEFERRED_GATE}"
      if [ -f "$$gate/hold" ]; then
        : > "$$gate/entered"
        while [ -f "$$gate/hold" ]; do sleep .05; done
      fi
      printf 'ready\n' > $@
    """,
)
genrule(
    name = "consume",
    srcs = [":pause", ":payload"],
    outs = ["materialized.bin"],
    tags = ["no-cache", "local"],
    cmd = "cp $(location :payload) $@",
)
"#;

pub(super) struct Lab {
    pub(super) scratch: std::path::PathBuf,
    executable: std::path::PathBuf,
}

impl Lab {
    pub(super) fn new(root: &TestRoot, executable: &Path) -> Result<Self> {
        if !executable.is_absolute() || !executable.is_file() {
            return Err("expected an absolute Bazel executable".into());
        }
        let version = process::output(
            Command::new(executable).env_clear().arg("--version"),
            RPC,
            4096,
        )?;
        if !version.status.success() || version.stdout != b"bazel 7.6.1\n" {
            return Err("expected Bazel 7.6.1".into());
        }
        let scratch = root.store("bazel")?.canonicalize()?;
        for directory in ["workspace", "home", "tmp", "gate"] {
            fs::create_dir(scratch.join(directory))?;
        }
        fs::write(
            scratch.join("workspace/WORKSPACE"),
            "workspace(name = \"disposable_deferred\")\n",
        )?;
        fs::write(scratch.join("workspace/BUILD.bazel"), FIXTURE)?;
        Ok(Self {
            scratch,
            executable: executable.into(),
        })
    }

    pub(super) fn build(
        &self,
        phase: &str,
        endpoint: SocketAddr,
        seed: bool,
    ) -> tokio::task::JoinHandle<std::result::Result<std::process::Output, String>> {
        let mut command = Command::new(&self.executable);
        command
            .current_dir(self.scratch.join("workspace"))
            .env_clear()
            .env("HOME", self.scratch.join("home"))
            .env("TMPDIR", self.scratch.join("tmp"))
            .env("PATH", "/usr/bin:/bin")
            .env("LC_ALL", "C")
            .args([
                "--ignore_all_rc_files",
                "--batch",
                "--host_jvm_args=-Xmx512m",
            ])
            .arg(format!(
                "--output_user_root={}",
                self.scratch.join("user").display()
            ))
            .arg(format!(
                "--output_base={}",
                self.scratch.join(phase).display()
            ))
            .args([
                "build",
                "--noenable_bzlmod",
                "--repository_disable_download",
                "--jobs=3",
                "--noshow_progress",
                "--color=no",
                "--remote_download_outputs=minimal",
                "--noremote_cache_compression",
                "--noexperimental_remote_cache_async",
                "--remote_retries=0",
                "--noremote_local_fallback",
                if seed {
                    "--remote_upload_local_results"
                } else {
                    "--noremote_upload_local_results"
                },
            ])
            .arg(format!("--remote_cache=grpc://{endpoint}"))
            .arg(format!(
                "--action_env=FORGE_DEFERRED_GATE={}",
                self.scratch.join("gate").display()
            ))
            .arg(format!(
                "--execution_log_json_file={}",
                self.scratch.join(format!("{phase}.json")).display()
            ))
            .arg("//:consume");
        tokio::task::spawn_blocking(move || {
            process::output(&mut command, Duration::from_secs(95), 128 << 10)
        })
    }

    pub(super) fn verify(
        &self,
        phase: &str,
        output: std::process::Output,
        remote: bool,
        expected: &[u8],
    ) -> Result<()> {
        use io::Read as _;
        if !output.status.success() {
            return Err(format!("Bazel {phase} failed: {output:?}").into());
        }
        if remote
            && String::from_utf8_lossy(&output.stderr).lines().any(|line| {
                let lower = line.to_ascii_lowercase();
                lower.contains("error:")
                    || (lower.contains("warning:")
                        && (lower.contains("remote") || lower.contains("cache")))
            })
        {
            return Err(format!("Bazel reported a remote error: {output:?}").into());
        }
        let bin = self.scratch.join("workspace/bazel-bin").canonicalize()?;
        if !bin.starts_with(self.scratch.join(phase)) {
            return Err("Bazel output did not come from the new output base".into());
        }
        let mut actual = Vec::new();
        fs::File::open(bin.join("materialized.bin"))?
            .take(expected.len() as u64 + 1)
            .read_to_end(&mut actual)?;
        if actual != expected {
            return Err("Bazel consumer produced the wrong bytes".into());
        }
        let mut log = Vec::new();
        fs::File::open(self.scratch.join(format!("{phase}.json")))?
            .take((1 << 20) + 1)
            .read_to_end(&mut log)?;
        if log.len() > 1 << 20 {
            return Err("Bazel execution log exceeded limit".into());
        }
        let mut matching = 0;
        for (index, row) in serde_json::Deserializer::from_slice(&log)
            .into_iter::<serde_json::Value>()
            .enumerate()
        {
            if index >= 32 {
                return Err("too many Bazel execution records".into());
            }
            let row = row?;
            let Some([path]) = row["listedOutputs"].as_array().map(Vec::as_slice) else {
                continue;
            };
            if row["mnemonic"] != "Genrule"
                || !path
                    .as_str()
                    .is_some_and(|path| path.ends_with("/payload.bin"))
            {
                continue;
            }
            let hit = row["cacheHit"].as_bool().unwrap_or(false);
            let runner = row["runner"].as_str();
            let right_runner = if remote {
                runner == Some("remote cache hit")
            } else {
                matches!(
                    runner,
                    Some("local" | "linux-sandbox" | "processwrapper-sandbox")
                )
            };
            if hit != remote
                || !right_runner
                || row
                    .get("exitCode")
                    .is_some_and(|code| code.as_i64() != Some(0))
            {
                return Err(format!("unexpected payload execution record: {row}").into());
            }
            matching += 1;
        }
        if matching != 1 {
            return Err(format!("expected one payload execution record, got {matching}").into());
        }
        Ok(())
    }
}
