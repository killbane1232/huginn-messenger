//! Process guard and temporary TCP setup shared by the independent client tests.
use anyhow::{bail, Context, Result};
use std::{
    env, fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};
pub struct Running(pub Child);
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn config(dir: &Path, port: u16, server: bool) -> Result<PathBuf> {
    fs::create_dir_all(dir)?;
    let link = if server {
        format!("type = TCPServerInterface\n listen_ip = 127.0.0.1\n listen_port = {port}")
    } else {
        format!("type = TCPClientInterface\n target_host = 127.0.0.1\n target_port = {port}")
    };
    let path = dir.join("config");
    fs::write(&path,format!("[reticulum]\n share_instance = No\n enable_transport = {server}\n[stamps]\n destination_cost = 8\n destination_value = 8\n pr_cost = 4\n pr_value = 4\n lr_cost = 4\n[interfaces]\n [[Test]]\n {link}\n enabled = Yes\n"))?;
    Ok(path)
}

pub fn wait(label: &str, mut done: impl FnMut() -> bool) -> Result<()> {
    let start = Instant::now();
    while !done() {
        if start.elapsed() > Duration::from_secs(85) {
            bail!("timeout waiting for {label}")
        }
        thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

pub fn server(root: &Path) -> Result<(Running, u16, String)> {
    let binary = PathBuf::from(
        env::var_os("MUNINN_TEST_BINARY")
            .filter(|value| !value.is_empty())
            .context("Set MUNINN_TEST_BINARY to a compatible Muninn executable")?,
    )
    .canonicalize()
    .context("Invalid test server binary")?;
    let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let log = root.join("muninn.log");
    let mut server = Running(
        Command::new(binary)
            .current_dir(root)
            // Keep the transport context and server data inside the test directory.
            .env("HOME", root)
            .env("MUNINN_STORE_DRIVER", "internal")
            .env(
                "MUNINN_RNS_CONFIG",
                config(&root.join("server"), port, true)?,
            )
            .stderr(fs::File::create(&log)?)
            .spawn()?,
    );
    let started = Instant::now();
    loop {
        let output = fs::read_to_string(&log)?;
        if let Some(address) = output
            .split_once("rns://")
            .and_then(|(_, rest)| rest.get(..32))
            .filter(|v| v.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Ok((server, port, address.to_owned()));
        }
        if let Some(status) = server.0.try_wait()? {
            bail!("Muninn exited with {status} before startup. {output}");
        }
        if started.elapsed() > Duration::from_secs(85) {
            bail!("Timeout waiting for Muninn. {output}");
        }
        thread::sleep(Duration::from_millis(100));
    }
}
