// Shared by several test binaries; dead in those that do not need a
// temp DB, which is fine for a support helper.
#[allow(dead_code)]
pub fn private_temp() -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.tempdir().unwrap()
}

#[cfg(unix)]
#[allow(dead_code)]
pub struct TestService {
    state: std::path::PathBuf,
    child: std::process::Child,
}

#[cfg(unix)]
#[allow(dead_code)]
impl TestService {
    pub fn start(state: &std::path::Path, config: Option<&std::path::Path>) -> Self {
        use std::process::{Command, Stdio};
        let mut command = Command::new(env!("CARGO_BIN_EXE_aelia"));
        command.env_clear().arg("serve");
        if let Some(config) = config {
            command.arg("--config").arg(config);
        }
        let child = command
            .arg("--state-dir")
            .arg(state)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut service = Self {
            state: state.to_owned(),
            child,
        };
        let until = std::time::Instant::now() + std::time::Duration::from_secs(4);
        loop {
            if service.command("status").output().unwrap().status.success() {
                return service;
            }
            assert!(
                service.child.try_wait().unwrap().is_none(),
                "service exited before readiness"
            );
            assert!(std::time::Instant::now() < until, "service was not ready");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    pub fn command(&self, argument: &str) -> std::process::Command {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_aelia"));
        command
            .env_clear()
            .env("AELIA_STATE_DIR", &self.state)
            .arg(argument);
        command
    }

    pub fn id(&self) -> u32 {
        self.child.id()
    }

    pub fn stop(mut self) {
        let output = self.command("stop").output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(self.child.wait().unwrap().success());
    }
}

#[cfg(unix)]
impl Drop for TestService {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.command("stop").output();
            if self.child.try_wait().ok().flatten().is_none() {
                let _ = self.child.kill();
            }
            let _ = self.child.wait();
        }
    }
}
