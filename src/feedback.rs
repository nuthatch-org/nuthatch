//! A user-initiated feedback line: a prefilled GitHub issue URL, printed and never opened or sent.
//!
//! Nothing here touches the network. The line carries the version, OS, the command name and how long
//! it took, all of which the operator can read in the URL before choosing to click it. It carries no
//! identifier, no path, no endpoint and no argument (RPC URLs hold API keys).

use std::time::Duration;

const ISSUES_NEW: &str = "https://github.com/nuthatch-org/nuthatch/issues/new";

/// Percent-encode everything outside the RFC 3986 unreserved set.
fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// The prefilled issue URL for `command` having run for `elapsed`.
pub fn url(command: &str, elapsed: Duration, version: &str, os: &str, arch: &str) -> String {
    let title = format!("{command}: feedback");
    let body = format!(
        "nuthatch {version}\nOS: {os} {arch}\nCommand: {command}\nDuration: {:.1}s\n\n\
         What happened, and what did you expect?\n",
        elapsed.as_secs_f64()
    );
    format!(
        "{ISSUES_NEW}?title={}&body={}",
        encode(&title),
        encode(&body)
    )
}

/// The line printed at the end of a command. Printing it is all that happens.
pub fn line(command: &str, elapsed: Duration) -> String {
    let u = url(
        command,
        elapsed,
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH,
    );
    format!("Feedback? Nothing was sent. To report this, open (it is prefilled): {u}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_is_pinned() {
        assert_eq!(
            url(
                "doctor",
                Duration::from_millis(2_340),
                "1.2.3",
                "linux",
                "x86_64"
            ),
            "https://github.com/nuthatch-org/nuthatch/issues/new?title=doctor%3A%20feedback\
             &body=nuthatch%201.2.3%0AOS%3A%20linux%20x86_64%0ACommand%3A%20doctor%0A\
             Duration%3A%202.3s%0A%0AWhat%20happened%2C%20and%20what%20did%20you%20expect%3F%0A"
        );
    }

    #[test]
    fn line_names_the_command_and_sends_nothing() {
        let l = line("doctor", Duration::from_secs(1));
        assert!(l.starts_with("Feedback? Nothing was sent."));
        assert!(l.contains("Command%3A%20doctor"));
        assert!(l.contains(&format!("nuthatch%20{}", env!("CARGO_PKG_VERSION"))));
    }
}
