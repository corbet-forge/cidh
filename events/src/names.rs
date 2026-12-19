//! Repository names and the keys of the ConfigMap, checked as cfrg-serve's `valid_repo` does.

use sha2::{Digest, Sha256};

/// `^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$`, and not `*/.`, `*/..`, `./*` or `../*`.
pub fn valid_repo(name: &str) -> bool {
    let Some((owner, repo)) = name.split_once('/') else {
        return false;
    };
    let part = |p: &str| {
        (1..=100).contains(&p.len())
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    };
    part(owner) && part(repo) && !(repo == "." || repo == ".." || owner == "." || owner == "..")
}

/// `<kind>.<first 16 hex digits of sha256(OWNER/REPO)>`
pub fn key_for(kind: &str, repo: &str) -> String {
    let digest = Sha256::digest(repo.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    format!("{kind}.{}", &hex[..16])
}

/// `date -u +%FT%TZ` for a Unix time in seconds.
pub fn utc_stamp(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Days since 1970-01-01 to a civil date (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_names() {
        for ok in ["o/r", "o2/r.2", "a-b_c.d/e", "a/..x", "a/.x"] {
            assert!(valid_repo(ok), "{ok}");
        }
        let long = "a".repeat(101);
        let max = "a".repeat(100);
        for bad in [
            "a/..", "a/.", "./a", "../a", "./a/b", "a/b/c", "", "o", "/a", "a/", "o/r\n", "o/ r",
            "a/b c",
        ] {
            assert!(!valid_repo(bad), "{bad:?}");
        }
        assert!(!valid_repo(&format!("{long}/a")));
        assert!(!valid_repo(&format!("a/{long}")));
        assert!(valid_repo(&format!("{max}/{max}")));
    }

    #[test]
    fn keys() {
        // printf '%s' o/r | sha256sum | cut -c1-16
        assert_eq!(key_for("rebasered", "o/r"), "rebasered.964584196b5c2751");
    }

    #[test]
    fn stamp() {
        assert_eq!(utc_stamp(0), "1970-01-01T00:00:00Z");
        assert_eq!(utc_stamp(1_766_131_995), "2025-12-19T08:13:15Z");
        assert_eq!(utc_stamp(951_782_400 + 86_399), "2000-02-29T23:59:59Z");
    }
}
