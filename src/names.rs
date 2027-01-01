//! Host names with several addresses, such as a headless Service of Kubernetes: each address is a server.
//!
//! The name stays what people see and what certificates are checked against.

use crate::config::Addresses;
use crate::net::is_path;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

/// How often we look whether the addresses are still the same. The answers of a cluster's DNS are valid about as long.
pub const AGAIN: Duration = Duration::from_secs(5);
/// A server that is known only by its name is not asked before we know what the name means, unless that takes longer.
const PATIENCE: Duration = Duration::from_secs(2);

/// The host, if it is a name.
fn host(address: &str) -> Option<&str> {
    let h = address.rsplit_once(':')?.0;
    (!is_path(address) && h.trim_matches(['[', ']']).parse::<IpAddr>().is_err()).then_some(h)
}
pub fn is_name(address: &str) -> bool {
    host(address).is_some()
}
pub fn any(all: &Addresses) -> bool {
    all.0.iter().any(|a| is_name(a))
}

/// The servers behind an address that has a name; None if nobody can say at the moment.
pub async fn look_up(address: &str) -> Option<Vec<String>> {
    #[cfg(debug_assertions)]
    if let Some(all) = for_tests(address) {
        return Some(servers(all));
    }
    match tokio::time::timeout(PATIENCE, tokio::net::lookup_host(address)).await {
        Ok(Ok(all)) => Some(servers(all.collect())),
        Ok(Err(e)) => {
            tracing::debug!("{address}: {e}");
            None
        }
        Err(_) => None,
    }
}

/// A server often has one address of each kind, IPv4 and IPv6. So we use one kind, that with more addresses.
fn servers(mut all: Vec<SocketAddr>) -> Vec<String> {
    all.sort();
    all.dedup();
    let (v4, v6): (Vec<_>, Vec<_>) = all.into_iter().partition(|a| a.is_ipv4());
    let of = if v6.len() > v4.len() { v6 } else { v4 };
    of.into_iter().map(|a| a.to_string()).collect()
}

/// Lines with a name and its addresses, in a file.
#[cfg(debug_assertions)]
fn for_tests(address: &str) -> Option<Vec<SocketAddr>> {
    let file = std::env::var_os("FUNCACHE_TEST_HOSTS")?;
    let (host, port) = address.rsplit_once(':')?;
    let text = std::fs::read_to_string(file).ok()?;
    let mut words = text.lines().map(str::split_whitespace).find_map(|mut w| (w.next()? == host).then_some(w))?;
    words.try_fold(vec![], |mut all, ip| {
        all.push(SocketAddr::new(ip.parse().ok()?, port.parse().ok()?));
        Some(all)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_a_name() {
        for (a, want) in [
            ("db:3306", true),
            ("db.shop.svc:3306", true),
            ("10.0.0.1:3306", false),
            ("[::1]:3306", false),
            ("/run/mysqld/mysqld.sock", false),
        ] {
            assert_eq!(is_name(a), want, "{a}");
        }
    }

    #[test]
    fn one_kind_of_address() {
        let of = |a: &[&str]| servers(a.iter().map(|a| a.parse().unwrap()).collect());
        assert_eq!(of(&["[::1]:1", "127.0.0.1:1"]), ["127.0.0.1:1"]);
        assert_eq!(of(&["10.0.0.2:1", "10.0.0.1:1", "10.0.0.2:1"]), ["10.0.0.1:1", "10.0.0.2:1"]);
        assert_eq!(of(&["[fd00::2]:1", "[fd00::1]:1", "10.0.0.2:1"]), ["[fd00::1]:1", "[fd00::2]:1"]);
        assert!(of(&[]).is_empty());
    }
}
