use anyhow::{Context, Result, ensure};
#[cfg(unix)]
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::{collections::BTreeMap, env, fs, path::Path, process::Stdio, time::Duration};
use tokio::{process::Command, time::timeout};

pub(crate) async fn run(
    directory: &Path,
    arguments: &[String],
    environment: &BTreeMap<String, String>,
    log: &Path,
    deadline: Option<Duration>,
) -> Result<bool> {
    fs::create_dir_all(log.parent().context("Log has no parent directory")?)?;
    let output = fs::File::create(log)?;
    let mut command = Command::new(&arguments[0]);
    command.args(&arguments[1..]).current_dir(directory);
    // Cargo's own runtime environment must not select the tool's compiler for an old release.
    for (key, _) in env::vars_os() {
        let name = key.to_string_lossy();
        if name.starts_with("CARGO_")
            || name.starts_with("TEMPORAL_")
            || name.starts_with("INTEG_")
            || name.starts_with("OTEL_")
            || matches!(name.as_ref(), "RUSTUP_TOOLCHAIN" | "CLI_VERSION_OVERRIDE")
        {
            command.env_remove(key);
        }
    }
    command
        .envs(environment)
        .stdin(Stdio::null())
        .stdout(output.try_clone()?)
        .stderr(output);
    let configuration = directory.join(".cargo/config.toml");
    if configuration.is_file() {
        let configuration: toml::Value = toml::from_str(&fs::read_to_string(configuration)?)?;
        if let Some(build_dir) = configuration["build"]
            .get("build-dir")
            .and_then(toml::Value::as_str)
        {
            let target = configuration["build"]["target-dir"]
                .as_str()
                .context("Isolated build directory requires an explicit target directory")?;
            command
                .env("CARGO_TARGET_DIR", target)
                .env("CARGO_BUILD_BUILD_DIR", build_dir)
                .env("CARGO_INCREMENTAL", "0")
                .env("RUSTC_WRAPPER", "")
                .env("RUSTC_WORKSPACE_WRAPPER", "")
                .env("SCCACHE_DISABLE", "1");
        }
    }
    #[cfg(unix)]
    command.as_std_mut().process_group(0);
    #[cfg(not(unix))]
    if deadline.is_some() {
        anyhow::bail!("Bounded integration execution currently requires a POSIX process group");
    }
    println!("+ {} (in {})", arguments.join(" "), directory.display());
    let mut child = command.spawn()?;
    let status = if let Some(deadline) = deadline {
        match timeout(deadline, child.wait()).await {
            Ok(status) => Some(status?),
            Err(_) => {
                #[cfg(unix)]
                {
                    let pid = Pid::from_raw(child.id().context("Missing child process ID")? as i32);
                    // Kill the group, not only Cargo, so a timed-out run cannot leave its server alive.
                    let _ = killpg(pid, Signal::SIGTERM);
                    if timeout(Duration::from_secs(5), child.wait()).await.is_err() {
                        let _ = killpg(pid, Signal::SIGKILL);
                        child.wait().await?;
                    }
                    let _ = killpg(pid, Signal::SIGKILL);
                }
                eprintln!(
                    "Native process-group watchdog expired; log: {}",
                    log.display()
                );
                None
            }
        }
    } else {
        Some(child.wait().await?)
    };
    let passed = status.is_some_and(|status| status.success());
    if !passed {
        eprintln!("Command failed; retained log: {}", log.display());
    }
    Ok(passed)
}

pub(crate) fn cargo_command(directory: &Path) -> Result<Vec<String>> {
    let configuration: toml::Value =
        toml::from_str(&fs::read_to_string(directory.join("rust-toolchain.toml"))?)?;
    let channel = configuration["toolchain"]["channel"]
        .as_str()
        .context("Missing pinned toolchain")?;
    Ok(["rustup", "run", channel, "cargo"]
        .into_iter()
        .map(str::to_owned)
        .collect())
}

pub(crate) fn compiler_version(directory: &Path) -> Result<String> {
    let mut arguments = cargo_command(directory)?;
    arguments.pop();
    arguments.extend(["rustc".to_owned(), "--version".to_owned()]);
    let output = std::process::Command::new(&arguments[0])
        .args(&arguments[1..])
        .env_remove("RUSTUP_TOOLCHAIN")
        .output()?;
    ensure!(
        output.status.success(),
        "Cannot identify the pinned compiler"
    );
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

pub(crate) async fn integration(
    directory: &Path,
    target: &Path,
    mut environment: BTreeMap<String, String>,
    arguments: &[String],
    log_prefix: &Path,
) -> Result<Option<&'static str>> {
    let lockfile = directory.join("Cargo.lock");
    let original_lock = fs::read(&lockfile).with_context(|| {
        format!(
            "No dependency lockfile at {}; explicitly resolve or supply the runtime lock",
            lockfile.display()
        )
    })?;
    let mut prefix = cargo_command(directory)?;
    prefix.push("integ-test".to_owned());
    let log_path = |suffix| {
        let mut path = log_prefix.as_os_str().to_owned();
        path.push(suffix);
        std::path::PathBuf::from(path)
    };
    environment.insert("CARGO_BUILD_JOBS".to_owned(), "2".to_owned());
    environment.insert("CARGO_TARGET_DIR".to_owned(), target.display().to_string());
    let mut build = prefix.clone();
    build.extend([
        "--just-build".to_owned(),
        "-c=--locked".to_owned(),
        "-c=--jobs=2".to_owned(),
    ]);
    build.extend_from_slice(arguments);
    if !run(
        directory,
        &build,
        &environment,
        &log_path(".build.log"),
        None,
    )
    .await?
    {
        return Ok(Some("compile"));
    }
    ensure!(
        fs::read(&lockfile)? == original_lock,
        "Build changed original dependency lockfile"
    );
    let mut execute = prefix;
    execute.extend(["-c=--locked".to_owned(), "-c=--jobs=2".to_owned()]);
    execute.extend_from_slice(arguments);
    let passed = run(
        directory,
        &execute,
        &environment,
        &log_path(".run.log"),
        Some(Duration::from_secs(180)),
    )
    .await?;
    ensure!(
        fs::read(lockfile)? == original_lock,
        "Execution changed original dependency lockfile"
    );
    Ok(if passed { None } else { Some("execution") })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use nix::{sys::stat::Mode, unistd::mkfifo};

    #[cfg(unix)]
    #[tokio::test]
    async fn watchdog_bounds_a_blocked_process_group() {
        let area = tempfile::tempdir().unwrap();
        let fifo = area.path().join("blocked");
        mkfifo(&fifo, Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
        let command = vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "cat \"$1\" & wait".to_owned(),
            "watchdog-test".to_owned(),
            fifo.display().to_string(),
        ];
        let result = run(
            area.path(),
            &command,
            &BTreeMap::new(),
            &area.path().join("watchdog.log"),
            Some(Duration::from_millis(100)),
        )
        .await
        .unwrap();
        assert!(!result);
    }
}
