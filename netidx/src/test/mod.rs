#[cfg(unix)]
mod kdc;

/// Run a test again in a process of its own, for one that reads or changes what
/// the whole process shares, or can hang it. `before` is shell that sets that
/// process up. True in that process, false in this one once it has passed there.
#[cfg(unix)]
pub(crate) fn alone(test: &str, before: &str) -> bool {
    const ALONE: &str = "NETIDX_TEST_ALONE";
    if std::env::var_os(ALONE).is_some_and(|t| t == test) {
        return true;
    }
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("{before} exec \"$0\" \"$@\""))
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(ALONE, test)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && said.contains("1 passed"),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    false
}

mod errors;
mod publisher;
pub(crate) mod republish;
mod resolver;
mod server_review;
mod subscriber_review;
pub(crate) mod tls_fixture;
