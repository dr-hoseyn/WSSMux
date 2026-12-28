use std::process::Command;

#[cfg(any(unix, windows))]
#[test]
fn native_config_path_survives_argument_parsing() {
    #[cfg(unix)]
    use std::os::unix::ffi::OsStringExt;
    #[cfg(windows)]
    use std::os::windows::ffi::OsStringExt;
    use std::{ffi::OsString, io::Write};

    let mut name = OsString::from(format!("wssmux-native-{}-", std::process::id()));
    #[cfg(unix)]
    name.push(OsString::from_vec(vec![0xff]));
    #[cfg(windows)]
    name.push(OsString::from_wide(&[0xd800]));
    name.push(".toml");
    let path = std::env::temp_dir().join(&name);
    assert!(path.to_str().is_none());
    std::fs::File::create_new(&path)
        .unwrap()
        .write_all(b"role='client'")
        .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_wssmux"))
        .args(["check", "--config"])
        .arg(&path)
        .output()
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing field `hub`"));
}

#[test]
fn malformed_config_reports_location_without_echoing_input() {
    let path = std::env::temp_dir().join(format!("wssmux-input-{}.toml", std::process::id()));
    let cases: &[(&[u8], &str)] = &[
        (b"# private-example\n\xff", "UTF-8 at byte 18"),
        (b"# comment\r\n# \xc3\xa9\xff", "line 2, column 4"),
        (b"# comment\nlimit = -1", "expected a nonnegative integer"),
        (
            b"# comment\nworkers = 'private-example'",
            "workers expects an integer",
        ),
        (b"# comment\nallow = ['private-example'", "unclosed array"),
        (
            b"# comment\nhealth = 'private-example'",
            "expected a boolean",
        ),
        (b"# comment\nprivate-example = true", "unknown field"),
        (
            b"# comment\nhub = 'private-example'",
            "invalid socket address",
        ),
    ];
    for (bytes, reason) in cases {
        use std::io::Write;
        std::fs::File::create_new(&path)
            .unwrap()
            .write_all(bytes)
            .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_wssmux"))
            .args(["check", "--config"])
            .arg(&path)
            .output()
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(output.status.code(), Some(1));
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            !error.contains("bytes: [") && !error.contains("private-example"),
            "{error}"
        );
        assert!(
            error.contains(reason) && error.contains("line 2"),
            "{error}"
        );
    }
}

#[test]
fn closed_stdout_returns_an_error_without_panicking() {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let output = Command::new(env!("CARGO_BIN_EXE_wssmux"))
        .arg("--version")
        .stdout(writer)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(!String::from_utf8_lossy(&output.stderr).contains("panicked"));
}
