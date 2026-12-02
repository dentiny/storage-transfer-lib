use std::process::Command;

use storage_transfer_lib::{TransferConfig, TransferLimits};
use tokio::sync::Semaphore;

const HTTP_ENV: &str = "STORAGE_TRANSFER_MAX_ONGOING_HTTP_REQUESTS";
const TEST_CASE_ENV: &str = "STORAGE_TRANSFER_CONFIG_TEST_CASE";

#[test]
fn environment_configuration() {
    let cases = [
        ("unset", None),
        ("one", Some("1".to_owned())),
        ("override", Some("128".to_owned())),
        ("maximum", Some(Semaphore::MAX_PERMITS.to_string())),
        ("invalid", Some("0".to_owned())),
        ("invalid", Some("".to_owned())),
        ("invalid", Some("abc".to_owned())),
        ("invalid", Some("-1".to_owned())),
        ("invalid", Some("1.5".to_owned())),
        ("invalid", Some((Semaphore::MAX_PERMITS + 1).to_string())),
        ("invalid", Some(format!("{}0", usize::MAX))),
    ];
    for (case, value) in cases {
        run_case(case, value.as_deref().map(std::ffi::OsStr::new));
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        run_case("invalid", Some(std::ffi::OsStr::from_bytes(b"\xff")));
    }
}

// Child processes isolate environment settings without unsafe global mutation.
fn run_case(case: &str, value: Option<&std::ffi::OsStr>) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--ignored", "--exact", "environment_configuration_child"])
        .env(TEST_CASE_ENV, case)
        .env_remove(HTTP_ENV);
    if let Some(value) = value {
        command.env(HTTP_ENV, value);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "case {case}, value {value:?}:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
#[ignore = "invoked in isolated child processes by environment_configuration"]
fn environment_configuration_child() {
    let case = std::env::var(TEST_CASE_ENV).unwrap();
    let defaults = TransferConfig::default();
    assert_eq!(defaults.limits.max_ongoing_http_requests(), 64);
    assert_eq!(TransferLimits::default().max_ongoing_http_requests(), 64);
    let result = TransferConfig::from_env();
    if case == "invalid" {
        assert!(result.unwrap_err().to_string().contains(HTTP_ENV));
        return;
    }
    let mut config = result.unwrap();
    let expected = match case.as_str() {
        "unset" => 64,
        "one" => 1,
        "override" => 128,
        "maximum" => Semaphore::MAX_PERMITS,
        _ => panic!("unknown case {case}"),
    };
    assert_eq!(config.limits.max_ongoing_http_requests(), expected);
    assert_eq!(config.limits.max_queued_objects(), 1024);
    assert_eq!(config.chunk_size, defaults.chunk_size);
    assert_eq!(config.read, defaults.read);
    assert_eq!(config.retry, defaults.retry);
    assert_eq!(config.timeout, defaults.timeout);
    config.limits = TransferLimits::new(config.limits.max_queued_objects(), 16).unwrap();
    assert_eq!(config.limits.max_ongoing_http_requests(), 16);
}
