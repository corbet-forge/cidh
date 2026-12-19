//! The shapes the old script re-checked, written out.

fn name_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-')
}

/// `^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`
pub fn owner_repo(s: &str) -> bool {
    match s.split_once('/') {
        Some((a, b)) => {
            !a.is_empty() && !b.is_empty() && a.bytes().all(name_char) && b.bytes().all(name_char)
        }
        None => false,
    }
}

/// `^[0-9a-f]{40}$`
pub fn commit(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// `^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$`
pub fn tag(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 128
        && b[0].is_ascii_alphanumeric()
        && b[1..]
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'+' | b'-'))
}

/// An upstream clone URL as owner/repo of the primary forge, lower case; anything else stays as it is. `hosts` are
/// the primary forge's URL prefixes, each ending in `/`, compared in lower case: a matching prefix is dropped, then
/// trailing slashes and a `.git` suffix.
pub fn normalise(url: &str, hosts: &[String]) -> String {
    let lower = url.to_ascii_lowercase();
    let rest = hosts
        .iter()
        .find_map(|p| lower.strip_prefix(&p.to_ascii_lowercase()))
        .unwrap_or(&lower);
    let rest = rest.trim_end_matches('/');
    rest.strip_suffix(".git").unwrap_or(rest).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shapes() {
        assert!(owner_repo("a/b") && owner_repo("A-b_c.d/e.f"));
        for bad in ["x", "a/b/c", "a/", "/b", "a;id/b", "a/b;id", ""] {
            assert!(!owner_repo(bad), "{bad}");
        }
        assert!(commit(&"a".repeat(40)) && !commit(&"A".repeat(40)) && !commit("abc"));
        assert!(
            tag("v1")
                && tag("1.0+x_y-z")
                && !tag("-v1")
                && !tag("v1;rm")
                && !tag(&"v".repeat(129))
                && tag(&"v".repeat(128))
                && !tag("")
        );
    }

    #[test]
    fn upstream_urls() {
        let hosts = [
            "https://git.example/".to_string(),
            "https://forge.example/".to_string(),
        ];
        assert_eq!(
            normalise("https://git.example/example-org/example-cli.git", &hosts),
            "example-org/example-cli"
        );
        assert_eq!(
            normalise("https://FORGE.example/Example-Org/Example-CLI/", &hosts),
            "example-org/example-cli"
        );
        assert_eq!(
            normalise("https://github.com/example-org/example-cli.git", &hosts),
            "https://github.com/example-org/example-cli"
        );
        assert_eq!(normalise("https://git.example/x/y.git/", &hosts), "x/y");
    }
}
