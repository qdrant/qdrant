use std::fmt;

use serde::Deserialize;
use url::Url;

/// List of remote targets that snapshots may be recovered from.
///
/// See [`AllowedSnapshotUrl`] for the matching rule of a single entry. A URL is allowed if it
/// matches at least one entry, so an empty list allows nothing.
///
/// Deserializes from a list of strings, or from a single string with comma separated entries, so
/// that it can be set through an environment variable.
#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(try_from = "AllowlistSource")]
pub struct SnapshotUrlAllowlist(Vec<AllowedSnapshotUrl>);

impl SnapshotUrlAllowlist {
    /// Check whether the given URL matches any entry of this allowlist.
    pub fn is_allowed(&self, url: &Url) -> bool {
        self.0.iter().any(|entry| entry.matches(url))
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AllowlistSource {
    List(Vec<String>),
    CommaSeparated(String),
}

impl TryFrom<AllowlistSource> for SnapshotUrlAllowlist {
    type Error = InvalidAllowedSnapshotUrl;

    fn try_from(source: AllowlistSource) -> Result<Self, Self::Error> {
        let entries = match source {
            AllowlistSource::List(entries) => entries,
            AllowlistSource::CommaSeparated(entries) => entries
                .split(',')
                .map(str::trim)
                .filter(|entry| !entry.is_empty())
                .map(String::from)
                .collect(),
        };

        entries
            .iter()
            .map(|entry| AllowedSnapshotUrl::parse(entry))
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

/// A single allowed target, configured as `scheme://host[:port][/path/prefix]`.
///
/// Entries and URLs are both parsed before they are compared, raw strings are never compared. A
/// URL matches an entry if all of these hold:
///
/// - the scheme (`http` or `https`) is the same
/// - the host matches, see [`HostPattern`]
/// - the port is the same, a missing port is the default port of the scheme (80 or 443)
/// - the path is the path of the entry or is below it, compared case sensitively by whole path
///   segments: `/snapshots` matches `/snapshots` and `/snapshots/a` but not `/snapshots-other`
///
/// The host and the path segments of an entry may contain `*` as wildcard. In a path segment it
/// matches any number of characters of that segment, it never matches a `/`.
///
/// User info, query string and fragment of a URL are ignored. If the entry has a path, URLs with
/// a percent-encoded slash or backslash in their path never match it, because the server may
/// decode these into path separators.
#[derive(Clone, Debug, Eq, PartialEq)]
struct AllowedSnapshotUrl {
    scheme: String,
    host: HostPattern,
    port: Option<u16>,
    /// Path segments a URL must start with, empty if all paths are allowed.
    path_prefix: Vec<String>,
}

/// Host of an allowlist entry.
///
/// Hosts are compared after normalization by the URL parser (case, IDNA, IP address notation).
/// Host names are never resolved, so a domain does not match its IP address.
#[derive(Clone, Debug, Eq, PartialEq)]
enum HostPattern {
    /// Host without wildcard, only matches the exact same host. Subdomains do not match.
    Exact(url::Host),
    /// Host with `*` wildcards, only matches domains. A wildcard matches any number of
    /// characters, including dots: `*.example.com` matches `a.example.com` and
    /// `a.b.example.com`, but not `example.com`.
    DomainGlob(String),
    /// Host with `*` wildcards that otherwise has only digits and dots, such as `10.0.*`. Only
    /// matches IPv4 addresses in dotted decimal notation, so that it can not match a domain like
    /// `10.0.example.com`. A wildcard matches any number of characters, including dots.
    Ipv4Glob(String),
}

impl HostPattern {
    fn matches(&self, host: url::Host<&str>) -> bool {
        match (self, host) {
            (Self::Exact(exact), host) => exact == &host.to_owned(),
            (Self::DomainGlob(pattern), url::Host::Domain(domain)) => glob_match(pattern, domain),
            (Self::DomainGlob(_), url::Host::Ipv4(_) | url::Host::Ipv6(_)) => false,
            (Self::Ipv4Glob(pattern), url::Host::Ipv4(ip)) => glob_match(pattern, &ip.to_string()),
            (Self::Ipv4Glob(_), url::Host::Domain(_) | url::Host::Ipv6(_)) => false,
        }
    }
}

/// Host name that stands in for a host with wildcards, which the URL parser may not accept.
const GLOB_HOST_PLACEHOLDER: &str = "glob.invalid";

impl AllowedSnapshotUrl {
    fn parse(entry: &str) -> Result<Self, InvalidAllowedSnapshotUrl> {
        let invalid = |reason| InvalidAllowedSnapshotUrl {
            entry: entry.to_string(),
            reason,
        };

        let (scheme, rest) = entry
            .split_once("://")
            .ok_or_else(|| invalid("it must have the format scheme://host[:port][/path]"))?;
        let (authority, path) = match rest.find('/') {
            Some(path_start) => rest.split_at(path_start),
            None => (rest, ""),
        };

        // Take a host with wildcards out of the entry, and parse the rest of it as usual
        let (url, glob_host) = if authority.contains('*') {
            let (host, port) = match authority.rsplit_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            };

            let host = host.to_ascii_lowercase();
            let is_host_char = |c| matches!(c, 'a'..='z' | '0'..='9' | '.' | '-' | '*');
            if host.is_empty() || !host.chars().all(is_host_char) {
                return Err(invalid(
                    "a host with wildcards may only have ASCII letters, digits, '.', '-' and '*'",
                ));
            }

            let is_ipv4_char = |c| matches!(c, '0'..='9' | '.' | '*');
            let glob_host = if host.chars().all(is_ipv4_char) && host.contains(|c| c != '*') {
                HostPattern::Ipv4Glob(host)
            } else {
                HostPattern::DomainGlob(host)
            };

            let port = port.map(|port| format!(":{port}")).unwrap_or_default();
            let url = format!("{scheme}://{GLOB_HOST_PLACEHOLDER}{port}{path}");
            (url, Some(glob_host))
        } else {
            (entry.to_string(), None)
        };

        let url = Url::parse(&url).map_err(|_| invalid("it is not a valid URL"))?;

        if !matches!(url.scheme(), "http" | "https") {
            return Err(invalid("the scheme must be http or https"));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(invalid("it must not have user info"));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(invalid("it must not have a query string or fragment"));
        }
        let Some(host) = url.host() else {
            return Err(invalid("it must have a host"));
        };

        Ok(Self {
            scheme: url.scheme().to_string(),
            host: glob_host.unwrap_or_else(|| HostPattern::Exact(host.to_owned())),
            port: url.port_or_known_default(),
            path_prefix: path_segments(url.path().trim_end_matches('/'))
                .map(String::from)
                .collect(),
        })
    }

    fn matches(&self, url: &Url) -> bool {
        url.scheme() == self.scheme
            && url.host().is_some_and(|host| self.host.matches(host))
            && url.port_or_known_default() == self.port
            && self.matches_path(url.path())
    }

    fn matches_path(&self, path: &str) -> bool {
        if self.path_prefix.is_empty() {
            return true;
        }

        let lowercase_path = path.to_ascii_lowercase();
        if lowercase_path.contains("%2f") || lowercase_path.contains("%5c") {
            return false;
        }

        let mut segments = path_segments(path);
        self.path_prefix.iter().all(|pattern| {
            segments
                .next()
                .is_some_and(|segment| glob_match(pattern, segment))
        })
    }
}

/// Segments of an absolute URL path, none for an empty path.
fn path_segments(path: &str) -> impl Iterator<Item = &str> {
    let path = path.strip_prefix('/').unwrap_or(path);
    let mut segments = path.split('/');
    if path.is_empty() {
        segments.next();
    }
    segments
}

/// Check whether `text` matches `pattern`, in which `*` matches any number of characters.
fn glob_match(pattern: &str, text: &str) -> bool {
    let Some((first, rest)) = pattern.split_once('*') else {
        return pattern == text;
    };
    let Some(mut text) = text.strip_prefix(first) else {
        return false;
    };

    // The part after the last wildcard must be at the end, all other parts match the earliest
    // position they are found at
    let (middle, last) = match rest.rsplit_once('*') {
        Some((middle, last)) => (Some(middle), last),
        None => (None, rest),
    };
    for part in middle.into_iter().flat_map(|middle| middle.split('*')) {
        let Some(found) = text.find(part) else {
            return false;
        };
        text = &text[found + part.len()..];
    }
    text.ends_with(last)
}

#[derive(Debug)]
pub struct InvalidAllowedSnapshotUrl {
    entry: String,
    reason: &'static str,
}

impl fmt::Display for InvalidAllowedSnapshotUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { entry, reason } = self;
        write!(
            f,
            "invalid snapshot URL allowlist entry {entry:?}: {reason}"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowlist(entries: &[&str]) -> SnapshotUrlAllowlist {
        let entries = entries.iter().map(|entry| entry.to_string()).collect();
        SnapshotUrlAllowlist::try_from(AllowlistSource::List(entries)).unwrap()
    }

    fn is_allowed(allowlist: &SnapshotUrlAllowlist, url: &str) -> bool {
        allowlist.is_allowed(&Url::parse(url).unwrap())
    }

    #[test]
    fn test_allowed_and_denied() {
        let allowlist = allowlist(&["https://snapshots.example.com", "http://10.0.0.5:8080"]);

        for url in [
            "https://snapshots.example.com",
            "https://snapshots.example.com/",
            "https://snapshots.example.com/any/path.snapshot?token=abc#fragment",
            "http://10.0.0.5:8080/a.snapshot",
        ] {
            assert!(is_allowed(&allowlist, url), "{url} must be allowed");
        }

        for url in [
            // Other host, subdomain, or host that only shares a prefix or suffix
            "https://other.example.com/a.snapshot",
            "https://sub.snapshots.example.com/a.snapshot",
            "https://snapshots.example.com.evil.test/a.snapshot",
            "https://evilsnapshots.example.com/a.snapshot",
            // Trailing dot is a different host
            "https://snapshots.example.com./a.snapshot",
            // Other scheme
            "http://snapshots.example.com/a.snapshot",
            "https://10.0.0.5:8080/a.snapshot",
            "ftp://snapshots.example.com/a.snapshot",
            "file:///snapshots.example.com/a.snapshot",
            // Other port
            "https://snapshots.example.com:8443/a.snapshot",
            "http://10.0.0.5/a.snapshot",
            "http://10.0.0.5:8081/a.snapshot",
            // Allowed host only in the path, query or fragment
            "https://evil.test/snapshots.example.com",
            "https://evil.test/?https://snapshots.example.com",
            "https://evil.test/#https://snapshots.example.com",
        ] {
            assert!(!is_allowed(&allowlist, url), "{url} must be denied");
        }
    }

    #[test]
    fn test_user_info() {
        let allowlist = allowlist(&["https://snapshots.example.com"]);

        // Allowed host as user info of another host
        for url in [
            "https://snapshots.example.com@evil.test/a.snapshot",
            "https://snapshots.example.com:443@evil.test/a.snapshot",
            "https://snapshots.example.com%2F@evil.test/a.snapshot",
        ] {
            assert!(!is_allowed(&allowlist, url), "{url} must be denied");
        }

        // User info does not change the target
        assert!(is_allowed(
            &allowlist,
            "https://user:password@snapshots.example.com/a.snapshot",
        ));
        assert!(is_allowed(
            &allowlist,
            "https://evil.test@snapshots.example.com/a.snapshot",
        ));

        // A backslash ends the host, the rest is a path on the allowed host
        let url = Url::parse("https://snapshots.example.com\\@evil.test/a.snapshot").unwrap();
        assert_eq!(url.host_str(), Some("snapshots.example.com"));
        assert_eq!(url.path(), "/@evil.test/a.snapshot");
        assert!(allowlist.is_allowed(&url));
    }

    #[test]
    fn test_port_and_case_normalization() {
        let allowlist = allowlist(&[
            "HTTPS://Snapshots.Example.COM",
            "http://plain.example.com:80/",
            "https://secure.example.com:8443",
        ]);

        for url in [
            "https://snapshots.example.com/a.snapshot",
            "https://SNAPSHOTS.example.com:443/a.snapshot",
            "hTTps://snapshots.EXAMPLE.com:0443/a.snapshot",
            "http://plain.example.com/a.snapshot",
            "http://plain.example.com:80/a.snapshot",
            "https://secure.example.com:8443/a.snapshot",
        ] {
            assert!(is_allowed(&allowlist, url), "{url} must be allowed");
        }

        for url in [
            // Default port of the other scheme
            "https://snapshots.example.com:80/a.snapshot",
            "http://plain.example.com:443/a.snapshot",
            // Entry with explicit port does not allow the default port
            "https://secure.example.com/a.snapshot",
        ] {
            assert!(!is_allowed(&allowlist, url), "{url} must be denied");
        }
    }

    #[test]
    fn test_ip_address_normalization() {
        let allowlist = allowlist(&["http://127.0.0.1:6333", "http://[::1]:6333"]);

        for url in [
            "http://127.0.0.1:6333/a.snapshot",
            // Other notations of the same IPv4 address
            "http://127.1:6333/a.snapshot",
            "http://0x7f.0.0.1:6333/a.snapshot",
            "http://2130706433:6333/a.snapshot",
            "http://[::1]:6333/a.snapshot",
            "http://[0:0:0:0:0:0:0:1]:6333/a.snapshot",
        ] {
            assert!(is_allowed(&allowlist, url), "{url} must be allowed");
        }

        for url in [
            "http://127.0.0.2:6333/a.snapshot",
            // A domain is not resolved, it never matches an IP address
            "http://localhost:6333/a.snapshot",
            "http://[::ffff:127.0.0.1]:6333/a.snapshot",
        ] {
            assert!(!is_allowed(&allowlist, url), "{url} must be denied");
        }
    }

    #[test]
    fn test_path_prefix() {
        for entry in [
            "https://snapshots.example.com/bucket/snapshots",
            "https://snapshots.example.com/bucket/snapshots/",
        ] {
            let allowlist = allowlist(&[entry]);

            for url in [
                "https://snapshots.example.com/bucket/snapshots",
                "https://snapshots.example.com/bucket/snapshots/",
                "https://snapshots.example.com/bucket/snapshots/a.snapshot?token=abc",
                "https://snapshots.example.com/bucket/snapshots/dir/a.snapshot",
                "https://snapshots.example.com/bucket/other/../snapshots/a.snapshot",
            ] {
                assert!(is_allowed(&allowlist, url), "{url} must be allowed");
            }

            for url in [
                "https://snapshots.example.com/",
                "https://snapshots.example.com/bucket",
                "https://snapshots.example.com/bucket/snapshots-other/a.snapshot",
                "https://snapshots.example.com/bucket/Snapshots/a.snapshot",
                "https://snapshots.example.com/other/bucket/snapshots/a.snapshot",
                "https://snapshots.example.com/?/bucket/snapshots/a.snapshot",
                // Path traversal, resolved by the URL parser
                "https://snapshots.example.com/bucket/snapshots/../secret",
                "https://snapshots.example.com/bucket/snapshots/%2e%2e/secret",
                "https://snapshots.example.com/bucket/snapshots/.%2E/secret",
                "https://snapshots.example.com/bucket/snapshots\\..\\secret",
                // Path traversal the server may resolve
                "https://snapshots.example.com/bucket/snapshots/..%2fsecret",
                "https://snapshots.example.com/bucket/snapshots/..%2Fsecret",
                "https://snapshots.example.com/bucket/snapshots/..%5Csecret",
            ] {
                assert!(!is_allowed(&allowlist, url), "{url} must be denied");
            }
        }

        // Without a path in the entry, encoded separators are not restricted
        let allowlist = allowlist(&["https://snapshots.example.com"]);
        assert!(is_allowed(
            &allowlist,
            "https://snapshots.example.com/bucket%2Fa.snapshot",
        ));
    }

    #[test]
    fn test_host_glob() {
        let allowlist = allowlist(&[
            "https://*.Example.com",
            "https://snapshots-*.example.org:8443/snapshots",
            "http://*:9000",
        ]);

        for url in [
            "https://a.example.com/a.snapshot",
            "https://A.B.example.com/a.snapshot",
            "https://snapshots-1.example.org:8443/snapshots/a.snapshot",
            "https://snapshots-.example.org:8443/snapshots",
            "http://anything.test:9000/a.snapshot",
            "http://localhost:9000/a.snapshot",
        ] {
            assert!(is_allowed(&allowlist, url), "{url} must be allowed");
        }

        for url in [
            // Wildcard entry does not include the parent domain
            "https://example.com/a.snapshot",
            "https://evilexample.com/a.snapshot",
            // Pattern must match the whole host
            "https://a.example.com.evil.test/a.snapshot",
            "https://evil.test/a.example.com",
            "https://a.example.com@evil.test/a.snapshot",
            // Scheme, port and path are still checked
            "http://a.example.com/a.snapshot",
            "https://a.example.com:8443/a.snapshot",
            "https://snapshots-1.example.org:8443/other/a.snapshot",
            "https://snapshots-1.example.org/snapshots/a.snapshot",
            "http://anything.test/a.snapshot",
            // Domain patterns never match IP addresses
            "http://127.0.0.1:9000/a.snapshot",
            "http://2130706433:9000/a.snapshot",
            "http://[::1]:9000/a.snapshot",
        ] {
            assert!(!is_allowed(&allowlist, url), "{url} must be denied");
        }
    }

    #[test]
    fn test_ipv4_glob() {
        let allowlist = allowlist(&["http://10.0.*:6333", "http://192.168.*.1"]);

        for url in [
            "http://10.0.0.1:6333/a.snapshot",
            "http://10.0.255.255:6333/a.snapshot",
            // Other notation of 10.0.0.1
            "http://167772161:6333/a.snapshot",
            "http://192.168.0.1/a.snapshot",
            "http://192.168.20.1/a.snapshot",
        ] {
            assert!(is_allowed(&allowlist, url), "{url} must be allowed");
        }

        for url in [
            "http://10.1.0.1:6333/a.snapshot",
            "http://10.0.0.1/a.snapshot",
            "http://110.0.0.1:6333/a.snapshot",
            "http://192.168.0.2/a.snapshot",
            // IPv4 patterns never match domains
            "http://10.0.evil.test:6333/a.snapshot",
            "http://10.0.0.1.evil.test:6333/a.snapshot",
            "http://192.168.evil.1.test/a.snapshot",
            "http://[::ffff:10.0.0.1]:6333/a.snapshot",
        ] {
            assert!(!is_allowed(&allowlist, url), "{url} must be denied");
        }
    }

    #[test]
    fn test_path_glob() {
        let allowlist = allowlist(&["https://snapshots.example.com/bucket-*/snap*/"]);

        for url in [
            "https://snapshots.example.com/bucket-a/snapshots",
            "https://snapshots.example.com/bucket-/snap/a.snapshot",
            "https://snapshots.example.com/bucket-a/snapshots/dir/a.snapshot",
        ] {
            assert!(is_allowed(&allowlist, url), "{url} must be allowed");
        }

        for url in [
            "https://snapshots.example.com/bucket-a",
            "https://snapshots.example.com/bucket/snapshots/a.snapshot",
            "https://snapshots.example.com/bucket-a/other/a.snapshot",
            // Wildcard does not match across path segments
            "https://snapshots.example.com/bucket-a/other/snapshots/a.snapshot",
            "https://snapshots.example.com/bucket-a/../snapshots/a.snapshot",
            "https://snapshots.example.com/bucket-a%2Fother/snapshots/a.snapshot",
        ] {
            assert!(!is_allowed(&allowlist, url), "{url} must be denied");
        }
    }

    #[test]
    fn test_glob_match() {
        for (pattern, text) in [
            ("", ""),
            ("abc", "abc"),
            ("*", ""),
            ("*", "abc"),
            ("a*", "a"),
            ("a*", "abc"),
            ("*c", "abc"),
            ("a*c", "ac"),
            ("a*c", "abcbc"),
            ("a*b*c", "abc"),
            ("a*b*c", "a1b2b3c"),
            ("**", "abc"),
            ("*b*", "abc"),
            ("*ab*ab", "abab"),
        ] {
            assert!(glob_match(pattern, text), "{pattern:?} must match {text:?}");
        }

        for (pattern, text) in [
            ("", "a"),
            ("abc", "ab"),
            ("abc", "abcd"),
            ("a*", "ba"),
            ("*c", "cb"),
            ("a*c", "abcb"),
            ("a*b*c", "acb"),
            ("*b*", "ac"),
            ("a*a", "a"),
            ("*ab*ab", "ab"),
            ("*ab*ab", "aba"),
        ] {
            assert!(
                !glob_match(pattern, text),
                "{pattern:?} must not match {text:?}",
            );
        }
    }

    #[test]
    fn test_empty_allows_nothing() {
        let allowlist = allowlist(&[]);
        assert!(!is_allowed(&allowlist, "https://snapshots.example.com/"));
        assert!(!is_allowed(&allowlist, "http://127.0.0.1/"));
    }

    #[test]
    fn test_invalid_entries() {
        for entry in [
            "",
            "snapshots.example.com",
            "snapshots.example.com:443",
            "*",
            "*.example.com",
            "https://",
            "https://*.example.com:*",
            "https://user@*.example.com",
            "https://*.example.com?token=abc",
            "https://*.example.com\\path",
            "https://*.exämple.com",
            "https://[*]",
            "*://snapshots.example.com",
            "ftp://snapshots.example.com",
            "file:///qdrant/snapshots",
            "https://user@snapshots.example.com",
            "https://user:password@snapshots.example.com",
            "https://snapshots.example.com/?token=abc",
            "https://snapshots.example.com/#fragment",
        ] {
            let result =
                SnapshotUrlAllowlist::try_from(AllowlistSource::List(vec![entry.to_string()]));
            assert!(result.is_err(), "entry {entry:?} must be rejected");
        }
    }

    #[test]
    fn test_comma_separated() {
        let source = AllowlistSource::CommaSeparated(
            "https://snapshots.example.com, http://10.0.0.5:8080/snapshots,".to_string(),
        );
        assert_eq!(
            SnapshotUrlAllowlist::try_from(source).unwrap(),
            allowlist(&[
                "https://snapshots.example.com",
                "http://10.0.0.5:8080/snapshots",
            ]),
        );

        let source = AllowlistSource::CommaSeparated(String::new());
        assert_eq!(
            SnapshotUrlAllowlist::try_from(source).unwrap(),
            allowlist(&[]),
        );
    }
}
