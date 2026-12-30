//! Authentication without stored credentials.
//!
//! The proxy answers the client with its own greeting, then logs in to the server under the client's name
//! with an authentication plugin that does not exist. The server replies with a request to switch to the
//! account's real plugin and a fresh challenge. That challenge is passed to the client and the answer back.
//! The server alone decides, so password changes, new users and any challenge-response plugin just work.

use super::wire::{Conn, error, get_lenenc, get_nul, parse_error, payload, put_lenenc, put_nul};
use anyhow::{Context, Result, anyhow, bail};
use aws_lc_rs::encoding::{AsDer, PublicKeyX509Der};
use aws_lc_rs::rsa::{
    KeySize, OAEP_SHA1_MGF1SHA1, OaepPrivateDecryptingKey, OaepPublicEncryptingKey, PrivateDecryptingKey,
    PublicEncryptingKey,
};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use bytes::{BufMut, Bytes, BytesMut};
use sha1::{Digest, Sha1};
use sha2::Sha256;

/// Not a real plugin, so the server always asks to switch.
pub const NO_PLUGIN: &str = "funcache_relay";
/// The answer is the password as it is, or a token as good as a password. Some clients send these only with TLS.
const CLEARTEXT: [&[u8]; 3] = [b"mysql_clear_password", b"dialog", b"authentication_openid_connect_client"];
const CACHING_SHA2: &[u8] = b"caching_sha2_password";

pub struct Rsa {
    key: OaepPrivateDecryptingKey,
    pem: Bytes,
}

impl Rsa {
    pub fn generate() -> Result<Self> {
        let k = PrivateDecryptingKey::generate(KeySize::Rsa2048).map_err(|_| anyhow!("generating an RSA key"))?;
        let der: PublicKeyX509Der = k.public_key().as_der().map_err(|_| anyhow!("encoding the RSA key"))?;
        let b = B64.encode(der.as_ref());
        let lines: Vec<&str> = b.as_bytes().chunks(64).map(|c| std::str::from_utf8(c).unwrap()).collect();
        let pem = format!("-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n", lines.join("\n"));
        Ok(Rsa { key: OaepPrivateDecryptingKey::new(k).map_err(|_| anyhow!("RSA key"))?, pem: pem.into() })
    }
    fn decrypt(&self, c: &[u8], salt: &[u8]) -> Result<Vec<u8>> {
        let mut out = vec![0; self.key.min_output_size()];
        let p = self
            .key
            .decrypt(&OAEP_SHA1_MGF1SHA1, c, &mut out, None)
            .map_err(|_| anyhow!("cannot decrypt the password"))?;
        Ok(xor(p, salt))
    }
}

fn xor(p: &[u8], salt: &[u8]) -> Vec<u8> {
    p.iter().enumerate().map(|(i, b)| b ^ salt[i % salt.len()]).collect()
}

/// Encrypt a nul-terminated password with the server's public key.
fn encrypt(pem: &[u8], pw: &[u8], salt: &[u8]) -> Result<Vec<u8>> {
    let t = std::str::from_utf8(pem)?;
    let b: String = t
        .lines()
        .filter(|l| !l.starts_with("-----"))
        .map(|l| l.trim_matches(|c: char| c.is_whitespace() || c == '\0'))
        .collect();
    let der = B64.decode(b).context("server public key")?;
    let k = PublicEncryptingKey::from_der(&der).map_err(|_| anyhow!("server public key"))?;
    let k = OaepPublicEncryptingKey::new(k).map_err(|_| anyhow!("server public key"))?;
    let mut out = vec![0; k.ciphertext_size()];
    k.encrypt(&OAEP_SHA1_MGF1SHA1, &xor(pw, salt), &mut out, None).map_err(|_| anyhow!("encrypting the password"))?;
    Ok(out)
}

/// The parts of a client's login that the proxy needs.
#[derive(Clone, Debug, Default)]
pub struct Login {
    pub caps: u32,
    pub max_packet: u32,
    pub charset: u16,
    pub user: String,
    pub db: String,
    /// Raw key/value pairs, each length-encoded.
    pub attrs: Bytes,
    /// Level that the client wants for zstd.
    pub zstd: u8,
}

impl Login {
    pub fn parse(p: &[u8]) -> Option<Self> {
        use super::wire::cap;
        if p.len() < 33 {
            return None;
        }
        let caps = u32::from_le_bytes(p[..4].try_into().ok()?);
        let mut l = Login {
            caps,
            max_packet: u32::from_le_bytes(p[4..8].try_into().ok()?),
            charset: p[8] as u16,
            ..Default::default()
        };
        let mut r = &p[32..];
        l.user = String::from_utf8_lossy(get_nul(&mut r)?).into_owned();
        let n = if caps & cap::PLUGIN_AUTH_LENENC != 0 {
            get_lenenc(&mut r)? as usize
        } else if caps & cap::SECURE_CONNECTION != 0 {
            let n = *r.first()? as usize;
            r = &r[1..];
            n
        } else {
            get_nul(&mut r)?;
            0
        };
        r = r.get(n..)?;
        if caps & cap::CONNECT_WITH_DB != 0 && !r.is_empty() {
            l.db = String::from_utf8_lossy(get_nul(&mut r)?).into_owned();
        }
        if caps & cap::PLUGIN_AUTH != 0 && !r.is_empty() {
            get_nul(&mut r);
        }
        l.attrs = Self::parse_attrs(caps, &mut r);
        l.zstd = r.first().copied().unwrap_or(0);
        Some(l)
    }
    fn parse_attrs(caps: u32, r: &mut &[u8]) -> Bytes {
        if caps & super::wire::cap::CONNECT_ATTRS == 0 {
            return Bytes::new();
        }
        let n = get_lenenc(r).unwrap_or(0) as usize;
        let (a, rest) = r.split_at_checked(n).unwrap_or_default();
        *r = rest;
        Bytes::copy_from_slice(a)
    }
    /// COM_CHANGE_USER payload.
    pub fn parse_change_user(p: &[u8], caps: u32) -> Option<Self> {
        let mut r = p.get(1..)?;
        let mut l = Login { caps, ..Default::default() };
        l.user = String::from_utf8_lossy(get_nul(&mut r)?).into_owned();
        let n = *r.first()? as usize;
        r = r.get(1 + n..)?;
        l.db = String::from_utf8_lossy(get_nul(&mut r)?).into_owned();
        if r.len() >= 2 {
            l.charset = u16::from_le_bytes([r[0], r[1]]);
            r = &r[2..];
            get_nul(&mut r);
            l.attrs = Self::parse_attrs(caps, &mut r);
        }
        Some(l)
    }

    fn put_attrs(&self, b: &mut BytesMut, client: &str) {
        let mut a = BytesMut::from(&self.attrs[..]);
        if !client.is_empty() {
            for s in ["_proxy_client", client] {
                put_lenenc(&mut a, s.len() as u64);
                a.extend_from_slice(s.as_bytes());
            }
        }
        put_lenenc(b, a.len() as u64);
        b.extend_from_slice(&a);
    }

    /// CONNECT_WITH_DB must be set only if there is a database.
    pub fn handshake_caps(&self) -> u32 {
        use super::wire::cap::CONNECT_WITH_DB as DB;
        if self.db.is_empty() { self.caps & !DB } else { self.caps | DB }
    }
    pub fn handshake_response(&self, auth: &[u8], plugin: &str, client: &str) -> BytesMut {
        use super::wire::cap;
        let mut b = BytesMut::new();
        let caps = self.handshake_caps();
        b.put_u32_le(caps);
        b.put_u32_le(self.max_packet);
        b.put_u8(self.charset as u8);
        b.put_bytes(0, 23);
        put_nul(&mut b, self.user.as_bytes());
        put_lenenc(&mut b, auth.len() as u64);
        b.extend_from_slice(auth);
        if !self.db.is_empty() {
            put_nul(&mut b, self.db.as_bytes());
        }
        put_nul(&mut b, plugin.as_bytes());
        if caps & cap::CONNECT_ATTRS != 0 {
            self.put_attrs(&mut b, client);
        }
        if caps & cap::ZSTD != 0 {
            b.put_u8(self.zstd);
        }
        b
    }
    pub fn change_user(&self, client: &str) -> BytesMut {
        let mut b = BytesMut::new();
        b.put_u8(0x11);
        put_nul(&mut b, self.user.as_bytes());
        b.put_u8(0);
        put_nul(&mut b, self.db.as_bytes());
        b.put_u16_le(self.charset);
        put_nul(&mut b, NO_PLUGIN.as_bytes());
        if self.caps & super::wire::cap::CONNECT_ATTRS != 0 {
            self.put_attrs(&mut b, client);
        }
        b
    }
}

pub enum Verdict {
    /// Final OK packet, not yet sent to the client.
    Ok(Bytes),
    /// ERR packet, not yet sent to the client.
    Denied(Bytes),
}

/// The user of the operating system that the proxy runs as.
fn own() -> &'static (u32, String) {
    static OWN: std::sync::OnceLock<(u32, String)> = std::sync::OnceLock::new();
    OWN.get_or_init(|| unsafe {
        let id = libc::geteuid();
        let mut p: libc::passwd = std::mem::zeroed();
        let (mut b, mut found) = ([0 as libc::c_char; 4096], std::ptr::null_mut());
        libc::getpwuid_r(id, &mut p, b.as_mut_ptr(), b.len(), &mut found);
        let name = (!found.is_null()).then(|| std::ffi::CStr::from_ptr(p.pw_name).to_string_lossy().into_owned());
        (id, name.unwrap_or_default())
    })
}

/// Pass the authentication dialogue between client and server until the server decides.
/// `reply` is the server's first answer; `cseq` is the last sequence number used with the client.
pub async fn relay(
    client: &mut Conn,
    cseq: &mut u8,
    back: &mut Conn,
    mut reply: (u8, Bytes),
    rsa: &Rsa,
    user: &str,
    cleartext_logins: bool,
) -> Result<Verdict> {
    // Through a Unix socket, a server can let users of the operating system in without a password. For the server, that
    // is the user that the proxy runs as, whoever the client is.
    if back.is_unix() && client.uid() != Some(own().0) && (reply.1.first() == Some(&0) || own().1 == user) {
        tracing::warn!(
            "login of {user:?} refused: the server would let the proxy in without a password. Run FunCache as another user \
             of the operating system, or set a host and port in backend.address"
        );
        let e = format!("Access denied for user '{user}' (FunCache uses the server's socket)");
        return Ok(Verdict::Denied(payload(&error(0, 1045, "28000", &e))));
    }
    let mut sha2 = false;
    let mut salt = Bytes::new();
    loop {
        // If the client now sends its password as it is, in TLS, or encrypted with a key that it asks for with this byte.
        let mut key = None;
        let (bseq, p) = &reply;
        match p.first() {
            Some(0x00) => return Ok(Verdict::Ok(p.clone())),
            Some(0xff) => return Ok(Verdict::Denied(p.clone())),
            // 2: the next factor, for accounts with several.
            Some(0xfe | 0x02) => {
                let mut r = &p[1..];
                let plugin = get_nul(&mut r);
                // The client may send its password only because its own connection is encrypted.
                let exposed = client.is_secure() && !back.is_secure() && !back.is_local();
                if exposed && !cleartext_logins && plugin.is_some_and(|p| CLEARTEXT.contains(&p)) {
                    tracing::warn!(
                        "login of {user:?} refused: its password would go to the server without encryption. Use TLS there \
                         (backend.tls), or set backend.cleartext_logins = true if the network is safe"
                    );
                    let e =
                        format!("Access denied for user '{user}' (FunCache has no encrypted connection to the server)");
                    return Ok(Verdict::Denied(payload(&error(0, 1045, "28000", &e))));
                }
                sha2 = plugin == Some(CACHING_SHA2);
                key = (plugin == Some(b"sha256_password")).then_some(1);
                salt = Bytes::copy_from_slice(r.strip_suffix(&[0]).unwrap_or(r));
            }
            Some(0x01) => {}
            _ => bail!("unexpected packet from the server during login"),
        }
        if sha2 && p[..] == [1, 4] {
            key = Some(2);
        }
        let mut bseq = bseq.wrapping_add(1);
        *cseq = cseq.wrapping_add(1);
        client.send_packet(*cseq, p).await?;
        if sha2 && p[..] == [1, 3] {
            // Fast path succeeded; the server goes on by itself.
            reply = back.packet().await?;
            continue;
        }
        let (s, mut answer) = client.packet().await.context("client left during login")?;
        *cseq = s;
        // An empty password is the same in both cases.
        let key = key.filter(|_| !answer.is_empty() && answer[..] != [0]);
        // Through a Unix socket: clients do either, and servers take sha256_password only encrypted.
        let plain = client.is_tls() || client.is_unix() && key.is_none_or(|ask| answer[..] != [ask]);
        let takes_plain = back.is_tls() || back.is_unix() && sha2;
        if let (Some(ask), true, false) = (key, plain, takes_plain) {
            // The client sent the password through TLS. Encrypt it for the plain server connection.
            anyhow::ensure!(!salt.is_empty(), "no challenge to encrypt with");
            back.send_packet(bseq, &[ask]).await?;
            let (s, k) = back.packet().await?;
            if k.first() == Some(&1) {
                bseq = s.wrapping_add(1);
                answer = encrypt(&k[1..], &answer, &salt)?.into();
            } else {
                tracing::warn!(
                    "login of {user:?}: the server has no RSA key to encrypt the password with, as is usual for MariaDB. \
                     This account needs TLS between FunCache and the server (backend.tls)"
                );
                reply = (s, k);
                continue;
            }
        } else if let (Some(ask), false, true) = (key, plain, takes_plain) {
            // The client wants a public key; the server expects a plain password inside TLS.
            anyhow::ensure!(!salt.is_empty(), "no challenge to decrypt with");
            if answer[..] == [ask] {
                let mut k = BytesMut::from(&[1u8][..]);
                k.extend_from_slice(&rsa.pem);
                *cseq = cseq.wrapping_add(1);
                client.send_packet(*cseq, &k).await?;
                let (s, a) = client.packet().await?;
                *cseq = s;
                answer = a;
            }
            answer = rsa.decrypt(&answer, &salt)?.into();
        }
        back.send_packet(bseq, &answer).await?;
        reply = back.packet().await?;
    }
}

fn scramble(plugin: &[u8], pw: &[u8], salt: &[u8]) -> Result<Vec<u8>> {
    if pw.is_empty() {
        return Ok(vec![]);
    }
    fn x(a: &[u8], b: &[u8]) -> Vec<u8> {
        a.iter().zip(b).map(|(a, b)| a ^ b).collect()
    }
    match plugin {
        b"mysql_native_password" => {
            let h1 = Sha1::digest(pw);
            let h3 = Sha1::new().chain_update(salt).chain_update(Sha1::digest(h1)).finalize();
            Ok(x(&h1, &h3))
        }
        CACHING_SHA2 => {
            let h1 = Sha256::digest(pw);
            let h3 = Sha256::new().chain_update(Sha256::digest(h1)).chain_update(salt).finalize();
            Ok(x(&h1, &h3))
        }
        p => bail!("authentication plugin {} is not supported for the prefetch user", String::from_utf8_lossy(p)),
    }
}

/// Log in with a known password (the prefetch account).
pub async fn login(back: &mut Conn, mut reply: (u8, Bytes), pw: &str) -> Result<()> {
    let mut salt = Bytes::new();
    loop {
        let (seq, p) = reply;
        let answer = match p.first() {
            Some(0x00) => return Ok(()),
            Some(0xff) => bail!("{}", parse_error(&p).1),
            Some(0xfe) => {
                let mut r = &p[1..];
                let plugin = get_nul(&mut r).unwrap_or(b"");
                salt = Bytes::copy_from_slice(r.strip_suffix(&[0]).unwrap_or(r));
                scramble(plugin, pw.as_bytes(), &salt)?
            }
            Some(0x01) if p[..] == [1, 3] => {
                reply = back.packet().await?;
                continue;
            }
            Some(0x01) if p[..] == [1, 4] => {
                let mut clear = pw.as_bytes().to_vec();
                clear.push(0);
                if back.is_secure() {
                    clear
                } else {
                    back.send_packet(seq.wrapping_add(1), &[2]).await?;
                    let (s, k) = back.packet().await?;
                    let c = encrypt(k.get(1..).unwrap_or(b""), &clear, &salt)?;
                    back.send_packet(s.wrapping_add(1), &c).await?;
                    reply = back.packet().await?;
                    continue;
                }
            }
            _ => bail!("unexpected packet from the server during login"),
        };
        back.send_packet(seq.wrapping_add(1), &answer).await?;
        reply = back.packet().await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rsa_round_trip() {
        let r = Rsa::generate().unwrap();
        let salt = b"12345678901234567890";
        let c = encrypt(&r.pem, b"secret pass\0", salt).unwrap();
        assert_eq!(r.decrypt(&c, salt).unwrap(), b"secret pass\0");
    }
    #[test]
    fn login_round_trip() {
        use super::super::wire::cap;
        let l = Login {
            caps: cap::OFFERED | cap::ZSTD,
            max_packet: 1 << 24,
            charset: 45,
            user: "u".into(),
            db: "d".into(),
            attrs: Bytes::from_static(b"\x01a\x01b"),
            zstd: 7,
        };
        let p = Login::parse(&l.handshake_response(b"xyz", "p", "")).unwrap();
        assert_eq!((p.user, p.db, p.charset, p.attrs), (l.user.clone(), l.db.clone(), 45, l.attrs.clone()));
        assert_eq!(p.zstd, 7);
        let p = Login::parse_change_user(&l.change_user(""), cap::OFFERED).unwrap();
        assert_eq!((p.user, p.db, p.charset, p.attrs), (l.user, l.db, 45, l.attrs));
    }
}
