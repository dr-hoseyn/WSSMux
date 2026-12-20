#![cfg(target_os = "linux")]

use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

struct Lab(PathBuf);

impl Drop for Lab {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Service(Child);

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Service {
    fn signal(&self, name: &str) {
        assert!(
            Command::new("kill")
                .args([name, &self.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }

    fn finish(&mut self) {
        wait(|| self.0.try_wait().unwrap().is_some_and(|s| s.success()));
    }
}

fn wait(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for service");
        thread::sleep(Duration::from_millis(50));
    }
}

impl Lab {
    fn command(&self, command: &str, role: &str) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_wssmux"));
        cmd.current_dir(&self.0)
            .args([command, "--config", &format!("{role}.toml")]);
        cmd
    }

    fn ready(&self, role: &str) -> bool {
        self.command("ready", role)
            .output()
            .unwrap()
            .status
            .success()
    }

    fn state(&self, role: &str, fragment: &str) -> bool {
        fs::read_to_string(self.0.join(format!("{role}.json"))).is_ok_and(|s| s.contains(fragment))
    }

    fn start(&self, role: &str) -> Service {
        Service(
            self.command(role, role)
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }
}

fn local() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").unwrap()
}

fn roundtrip(stream: &mut TcpStream, data: &[u8]) {
    stream.write_all(data).unwrap();
    let mut buf = vec![0; data.len()];
    stream.read_exact(&mut buf).unwrap();
    assert_eq!(buf, data);
}

#[test]
fn live_reload_and_graceful_drain() {
    let dir = std::env::temp_dir().join(format!("wssmux-lifecycle-{}", std::process::id()));
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let lab = Lab(dir);
    for file in ["valid.der", "valid-key.der", "root.der"] {
        fs::copy(Path::new("../fixtures/pki").join(file), lab.0.join(file)).unwrap();
    }
    fs::write(lab.0.join("token"), "local-test-credential-only").unwrap();
    for file in ["valid-key.der", "token"] {
        fs::set_permissions(lab.0.join(file), fs::Permissions::from_mode(0o400)).unwrap();
    }
    let (control, ingress, backend) = (local(), local(), local());
    let hub = control.local_addr().unwrap();
    let user = ingress.local_addr().unwrap();
    let target = backend.local_addr().unwrap();
    let common = format!("hub = \"{hub}\"\ntoken_file = \"token\"\nworkers = 1\n");
    fs::write(
        lab.0.join("server.toml"),
        format!(
            r#"{common}
role = "server"
cert = "valid.der"
key = "valid-key.der"
map = ["{user}={target}"]
status_file = "server.json"
"#
        ),
    )
    .unwrap();
    let client_config = format!(
        r#"{common}
role = "client"
ca = "root.der"
name = "test.local"
allow = ["{target}"]
status_file = "client.json"
health = true
"#
    );
    let path = lab.0.join("client.toml");
    fs::write(&path, &client_config).unwrap();
    for mode in [0o644, 0o700, 0o600, 0o400] {
        fs::set_permissions(lab.0.join("token"), fs::Permissions::from_mode(mode)).unwrap();
        let valid = lab
            .command("check", "client")
            .output()
            .unwrap()
            .status
            .success();
        assert_eq!(valid, matches!(mode, 0o600 | 0o400), "mode {mode:o}");
    }
    drop((control, ingress));
    let mut server = lab.start("server");
    wait(|| lab.state("server", "\"running\""));
    let mut client = lab.start("client");
    wait(|| lab.ready("server") && lab.ready("client"));

    let mut stream = TcpStream::connect(user).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let echo = thread::spawn(move || {
        let (mut peer, _) = backend.accept().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        std::io::copy(&mut peer.try_clone().unwrap(), &mut peer).unwrap();
    });
    roundtrip(&mut stream, b"before reload");
    fs::write(&path, format!("{client_config}interval = 37\n")).unwrap();
    client.signal("-HUP");
    wait(|| lab.state("client", "\"interval\":37"));
    roundtrip(&mut stream, b"after reload");

    assert!(
        lab.command("probe", "client")
            .output()
            .unwrap()
            .status
            .success()
    );
    server.signal("-TERM");
    wait(|| lab.state("server", "\"draining\""));
    assert!(!lab.ready("server"));
    assert!(
        !lab.command("probe", "client")
            .output()
            .unwrap()
            .status
            .success(),
        "a draining server must not advertise itself as available"
    );
    // The TCP handshake may succeed while the listener is still draining,
    // but no new user may be forwarded to the backend.
    if let Ok(mut extra) = TcpStream::connect_timeout(&user, Duration::from_secs(1)) {
        extra
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        match extra.read(&mut [0]) {
            Ok(0) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("expected closed admission, got {other:?}"),
        }
    }
    roundtrip(&mut stream, b"while draining");
    drop(stream);
    echo.join().unwrap();
    server.finish();
    assert!(lab.state("server", "\"stopped\""));
    client.signal("-TERM");
    client.finish();
    assert!(lab.state("client", "\"stopped\""));
}
