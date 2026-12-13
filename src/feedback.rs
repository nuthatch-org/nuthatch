//! One-click feedback links for a command's last lines.
//!
//! User-initiated only: this builds a prefilled GitHub new-issue URL and prints it. Nothing is
//! sent anywhere; the operator opens the link, or does not. The URL carries the command name, the
//! outcome, the duration, the nuthatch version, the OS and the architecture, and nothing else:
//! no paths, hostnames, usernames, environment values, RPC URLs or addresses.
//!
//! Set `NUTHATCH_NO_FEEDBACK=1` to silence the line. It is also never printed in machine output
//! modes (`--json`).

use std::time::Duration;

const NEW_ISSUE: &str = "https://github.com/nuthatch-org/nuthatch/issues/new";

/// What the command did, as far as the feedback link is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Worked,
    Broke,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Outcome::Worked => "worked",
            Outcome::Broke => "broke",
        }
    }
}

/// Percent-encode everything outside the RFC 3986 unreserved set, byte by byte over UTF-8.
fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// The prefilled new-issue URL. Pure: every input is a parameter.
pub fn url_for(
    command: &str,
    outcome: Outcome,
    duration: Duration,
    version: &str,
    os: &str,
    arch: &str,
) -> String {
    let title = format!("{command}: {}", outcome.as_str());
    let body = format!(
        "command: {command}\noutcome: {}\nduration: {:.1}s\nversion: {version}\nos: {os}\narch: {arch}\n\nWhat happened?\n",
        outcome.as_str(),
        duration.as_secs_f64(),
    );
    format!(
        "{NEW_ISSUE}?title={}&body={}",
        encode(&title),
        encode(&body)
    )
}

/// The two-link line, using this build's version, OS and architecture. Pure. Both outcomes get a
/// link, so the reader picks; the command's own result is not assumed.
pub fn line(command: &str, duration: Duration) -> String {
    let link = |o| {
        url_for(
            command,
            o,
            duration,
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH,
        )
    };
    format!(
        "Worked? Broke? Tell us in one click: worked: {}  broke: {}",
        link(Outcome::Worked),
        link(Outcome::Broke)
    )
}

/// Whether the line should be printed. `opt_out` is the value of `NUTHATCH_NO_FEEDBACK`.
pub fn enabled(machine_output: bool, opt_out: Option<&str>) -> bool {
    !machine_output && !matches!(opt_out, Some(v) if !v.is_empty() && v != "0")
}

/// Write the line to `w` if enabled. Split from [`print`] so tests can capture it.
pub fn write_to<W: std::io::Write>(
    w: &mut W,
    command: &str,
    duration: Duration,
    machine_output: bool,
    opt_out: Option<&str>,
) -> std::io::Result<()> {
    if enabled(machine_output, opt_out) {
        writeln!(w, "{}", line(command, duration))?;
    }
    Ok(())
}

/// Print the feedback line to stderr as the last output of `command`. Reads only the
/// `NUTHATCH_NO_FEEDBACK` variable. Other commands (E4's `pm export`) call this too.
pub fn print(command: &str, duration: Duration, machine_output: bool) {
    let opt_out = std::env::var("NUTHATCH_NO_FEEDBACK").ok();
    let _ = write_to(
        &mut std::io::stderr(),
        command,
        duration,
        machine_output,
        opt_out.as_deref(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(s: &str) -> String {
        let b = s.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < b.len() {
            if b[i] == b'%' {
                out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
                i += 3;
            } else {
                out.push(b[i]);
                i += 1;
            }
        }
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn encodes_reserved_characters() {
        assert_eq!(encode("a b&c#d+e\nf"), "a%20b%26c%23d%2Be%0Af");
        assert_eq!(encode("AZaz09-._~"), "AZaz09-._~");
    }

    #[test]
    fn non_ascii_round_trips() {
        let s = "héllo – 日本 🐦";
        let e = encode(s);
        assert!(e.is_ascii());
        assert_eq!(decode(&e), s);
    }

    #[test]
    fn url_has_the_fields_and_nothing_else() {
        let u = url_for(
            "doctor",
            Outcome::Broke,
            Duration::from_millis(2500),
            "1.2.3",
            "linux",
            "x86_64",
        );
        assert!(u.starts_with("https://github.com/nuthatch-org/nuthatch/issues/new?title="));
        let (_, rest) = u.split_once("&body=").unwrap();
        let body = decode(rest);
        assert_eq!(
            body,
            "command: doctor\noutcome: broke\nduration: 2.5s\nversion: 1.2.3\nos: linux\narch: x86_64\n\nWhat happened?\n"
        );
        assert!(!u.contains(' ') && !u.contains('\n'));
    }

    #[test]
    fn real_line_has_version_os_command_and_no_identity() {
        let l = line("doctor", Duration::from_secs(3));
        for needle in [
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            "doctor",
            "3.0s",
        ] {
            assert!(decode(&l).contains(needle), "{needle}");
        }
        assert!(l.starts_with("Worked? Broke? Tell us in one click:"));
        assert_eq!(l.lines().count(), 1);
        for var in ["HOME", "USER", "PWD"] {
            if let Ok(v) = std::env::var(var) {
                if v.len() > 3 {
                    assert!(!decode(&l).contains(&v), "{var} leaked");
                }
            }
        }
    }

    #[test]
    fn writes_only_the_line_and_honours_opt_outs() {
        let d = Duration::from_secs(1);
        let mut buf = Vec::new();
        write_to(&mut buf, "doctor", d, false, None).unwrap();
        let s = String::from_utf8(buf).unwrap();
        assert!(s.ends_with('\n') && s.lines().count() == 1);
        assert!(s.starts_with("Worked? Broke?"));

        for (machine, env) in [(true, None), (false, Some("1"))] {
            let mut buf = Vec::new();
            write_to(&mut buf, "doctor", d, machine, env).unwrap();
            assert!(buf.is_empty());
        }
        assert!(enabled(false, Some("0")));
        assert!(enabled(false, Some("")));
    }
}
