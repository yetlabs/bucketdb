//! The signed HTTP calls the clouds have in common: AWS's Signature V4, or Google's
//! V4 with HMAC keys, which is the same with other names; path-style URLs; a call the
//! network lost sent once more; an answer that says to slow down waited out.

use crate::bucket::{Config, Get, Put, Stats, Version};
use chrono::{DateTime, Utc};
use ring::{digest, hmac};
use std::io;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// What tells one V4 signature from another.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Dialect {
    /// The cloud's name, for messages.
    name: &'static str,
    /// `AWS4`: before the algorithm's name and the secret key.
    version: &'static str,
    /// `x-amz-`: the headers with it are signed.
    prefix: &'static str,
    service: &'static str,
    terminator: &'static str,
    /// How long to go on after answers of 429; zero: they are errors.
    patience: Duration,
}

impl Dialect {
    pub const fn aws(name: &'static str, patience: Duration) -> Dialect {
        Dialect {
            name,
            version: "AWS4",
            prefix: "x-amz-",
            service: "s3",
            terminator: "aws4_request",
            patience,
        }
    }

    pub const fn google(name: &'static str, patience: Duration) -> Dialect {
        Dialect {
            name,
            version: "GOOG4",
            prefix: "x-goog-",
            service: "storage",
            terminator: "goog4_request",
            patience,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    Get,
    Put,
    Delete,
}

impl Method {
    fn name(self) -> &'static str {
        match self {
            Method::Get => "GET",
            Method::Put => "PUT",
            Method::Delete => "DELETE",
        }
    }
}

/// One call. Its query is given canonical: the pairs URI-encoded and sorted.
#[derive(Debug)]
pub(crate) struct Call<'a> {
    method: Method,
    /// Empty: the bucket itself.
    key: &'a str,
    query: &'a str,
    headers: Vec<(&'static str, String)>,
    body: &'a [u8],
}

impl<'a> Call<'a> {
    pub fn new(method: Method, key: &'a str) -> Call<'a> {
        Call {
            method,
            key,
            query: "",
            headers: Vec::new(),
            body: &[],
        }
    }

    pub fn query(mut self, query: &'a str) -> Call<'a> {
        self.query = query;
        self
    }

    pub fn body(mut self, body: &'a [u8]) -> Call<'a> {
        self.body = body;
        self
    }

    pub fn header(mut self, name: &'static str, value: impl Into<String>) -> Call<'a> {
        self.headers.push((name, value.into()));
        self
    }

    /// Bytes start..start+len of the object.
    pub fn range(self, range: Option<(u64, u64)>) -> Call<'a> {
        match range {
            Some((start, len)) => self.header("range", format!("bytes={start}-{}", start + len - 1)),
            None => self,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Answer {
    pub status: u16,
    headers: ureq::http::HeaderMap,
    body: Vec<u8>,
    /// The first try got no answer.
    resent: bool,
}

impl Answer {
    pub fn header(&self, name: &str) -> String {
        self.headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string()
    }
}

#[derive(Debug)]
pub(crate) struct Http {
    pub cfg: Config,
    dialect: Dialect,
    host: String,
    agent: ureq::Agent,
    pub stats: Stats,
}

impl Http {
    pub fn new(cfg: Config, dialect: Dialect) -> Http {
        let host = cfg
            .endpoint
            .split_once("://")
            .map_or(cfg.endpoint.as_str(), |(_, h)| h)
            .to_string();
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(60)))
            .max_idle_connections_per_host(64)
            .build()
            .new_agent();
        Http {
            cfg,
            dialect,
            host,
            agent,
            stats: Stats::default(),
        }
    }

    /// Sends a call, whatever the status it gets.
    ///
    /// A pooled connection the server closed, or a call that outlived its timeout while
    /// the process was frozen (a Lambda between invocations), is tried once more. A
    /// conditional PUT that did land the first time is refused the second: the caller
    /// reads the key again.
    pub fn send(&self, call: &Call<'_>) -> io::Result<Answer> {
        let hash = hex::encode(digest::digest(&digest::SHA256, call.body));
        let started = Instant::now();
        let mut pause = Duration::from_millis(100);
        let mut resent = false;
        loop {
            let mut answer = match self.once(call, &hash) {
                Err(e) if !resent && transient(&e) => {
                    resent = true;
                    continue;
                }
                r => r.map_err(io::Error::other)?,
            };
            // Refused before it was looked at: nothing was written.
            if answer.status == 429 && started.elapsed() + pause < self.dialect.patience {
                self.stats.throttled.fetch_add(1, Ordering::Relaxed);
                // Up to half more, so that sidecars told together do not come back so.
                let part = f64::from(Utc::now().timestamp_subsec_micros() % 1000) / 2000.0;
                std::thread::sleep(pause.mul_f64(1.0 + part));
                pause = (pause * 2).min(Duration::from_secs(1));
                continue;
            }
            answer.resent = resent;
            let (calls, bytes, n) = match call.method {
                Method::Get => (&self.stats.gets, &self.stats.get_bytes, answer.body.len()),
                Method::Put => (&self.stats.puts, &self.stats.put_bytes, call.body.len()),
                Method::Delete => return Ok(answer),
            };
            calls.fetch_add(1, Ordering::Relaxed);
            bytes.fetch_add(n as u64, Ordering::Relaxed);
            return Ok(answer);
        }
    }

    fn once(&self, call: &Call<'_>, hash: &str) -> Result<Answer, ureq::Error> {
        let path = self.path(call.key);
        let mut url = format!("{}{path}", self.cfg.endpoint);
        if !call.query.is_empty() {
            url.push('?');
            url.push_str(call.query);
        }
        let mut req = ureq::http::Request::builder().method(call.method.name()).uri(url);
        for (k, v) in self.sign(call, &path, hash, Utc::now()) {
            req = req.header(k, v);
        }
        let res = if call.method == Method::Put {
            self.agent.run(req.body(call.body)?)?
        } else {
            self.agent.run(req.body(())?)?
        };
        let (parts, mut body) = res.into_parts();
        Ok(Answer {
            status: parts.status.as_u16(),
            headers: parts.headers,
            body: body.with_config().limit(u64::MAX).read_to_vec()?,
            resent: false,
        })
    }

    fn path(&self, key: &str) -> String {
        let mut p = format!("/{}", self.cfg.bucket);
        if !key.is_empty() {
            for seg in key.split('/') {
                p.push('/');
                p.push_str(&uri_encode(seg));
            }
        }
        p
    }

    /// The call's headers, and the V4 signature of it last.
    fn sign(&self, call: &Call<'_>, path: &str, hash: &str, now: DateTime<Utc>) -> Vec<(String, String)> {
        let Dialect {
            version,
            prefix,
            service,
            terminator,
            ..
        } = self.dialect;
        let region = &self.cfg.region;
        let time = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date = &time[..8];
        let mut headers: Vec<(String, String)> = call
            .headers
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        headers.push((format!("{prefix}content-sha256"), hash.to_string()));
        headers.push((format!("{prefix}date"), time.clone()));
        if let Some(t) = &self.cfg.session_token {
            headers.push((format!("{prefix}security-token"), t.clone()));
        }
        // Not among the headers sent: ureq writes Host from the URL.
        let host = ("host".to_string(), self.host.clone());
        let mut signed: Vec<&(String, String)> = headers.iter().filter(|(k, _)| k.starts_with(prefix)).collect();
        signed.push(&host);
        signed.sort();
        let mut canonical_headers = String::new();
        for (k, v) in &signed {
            canonical_headers.push_str(&format!("{k}:{}\n", v.trim()));
        }
        let names: Vec<&str> = signed.iter().map(|(k, _)| k.as_str()).collect();
        let names = names.join(";");
        let canonical = format!(
            "{}\n{path}\n{}\n{canonical_headers}\n{names}\n{hash}",
            call.method.name(),
            call.query
        );
        let scope = format!("{date}/{region}/{service}/{terminator}");
        let to_sign = format!(
            "{version}-HMAC-SHA256\n{time}\n{scope}\n{}",
            hex::encode(digest::digest(&digest::SHA256, canonical.as_bytes()))
        );
        let mut key = hmac(format!("{version}{}", self.cfg.secret_key).as_bytes(), date.as_bytes());
        for part in [region.as_str(), service, terminator] {
            key = hmac(&key, part.as_bytes());
        }
        let signature = hex::encode(hmac(&key, to_sign.as_bytes()));
        headers.push((
            "authorization".to_string(),
            format!(
                "{version}-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={names}, Signature={signature}",
                self.cfg.access_key
            ),
        ));
        headers
    }

    /// The error a status the caller did not expect is.
    pub fn refused(&self, what: &str, key: &str, answer: &Answer) -> io::Error {
        let body = String::from_utf8_lossy(&answer.body);
        io::Error::other(format!(
            "{} {what} {key}: HTTP {}: {}",
            self.dialect.name,
            answer.status,
            body.chars().take(300).collect::<String>()
        ))
    }

    /// Reads a GET's answer; etag makes the version's of its headers.
    pub fn found(&self, key: &str, answer: Answer, etag: impl Fn(&Answer) -> io::Result<String>) -> io::Result<Get> {
        match answer.status {
            200 | 206 => Ok(Get::Found {
                etag: etag(&answer)?,
                body: answer.body,
            }),
            304 => Ok(Get::NotModified),
            404 => Ok(Get::NotFound),
            _ => Err(self.refused("GET", key, &answer)),
        }
    }

    /// Reads a PUT's answer, as [`Http::found`].
    pub fn written(&self, key: &str, answer: &Answer, etag: impl Fn(&Answer) -> io::Result<String>) -> io::Result<Put> {
        match answer.status {
            200 => Ok(Put::Done { etag: etag(answer)? }),
            // 409: a concurrent conditional write to the same key, as S3 answers it.
            412 | 409 => Ok(Put::PreconditionFailed { resent: answer.resent }),
            _ => Err(self.refused("PUT", key, answer)),
        }
    }

    pub fn delete(&self, key: &str) -> io::Result<()> {
        let answer = self.send(&Call::new(Method::Delete, key))?;
        match answer.status {
            200 | 204 | 404 => Ok(()),
            _ => Err(self.refused("DELETE", key, &answer)),
        }
    }

    pub fn enable_versioning(&self) -> io::Result<()> {
        let body = "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>";
        let call = Call::new(Method::Put, "").query("versioning=").body(body.as_bytes());
        let answer = self.send(&call)?;
        match answer.status {
            200 => Ok(()),
            _ => Err(self.refused("PUT versioning", &self.cfg.bucket, &answer)),
        }
    }

    /// Every version of the keys under prefix, page after page; header goes with each.
    pub fn versions(&self, prefix: &str, header: Option<(&'static str, &str)>) -> io::Result<Vec<Version>> {
        let mut out = Vec::new();
        let mut marker: Option<(String, String)> = None;
        loop {
            // Canonical: the pairs sorted by name.
            let mut pairs = vec![("prefix", uri_encode(prefix)), ("versions", String::new())];
            if let Some((key, id)) = &marker {
                pairs.push(("key-marker", uri_encode(key)));
                pairs.push(("version-id-marker", uri_encode(id)));
            }
            pairs.sort();
            let query: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
            let query = query.join("&");
            let mut call = Call::new(Method::Get, "").query(&query);
            if let Some((name, value)) = header {
                call = call.header(name, value);
            }
            let answer = self.send(&call)?;
            if answer.status != 200 {
                return Err(self.refused("GET versions", prefix, &answer));
            }
            let xml = String::from_utf8_lossy(&answer.body);
            out.extend(parse_versions(&xml));
            if tag(&xml, "IsTruncated").as_deref() != Some("true") {
                return Ok(out);
            }
            let (Some(key), Some(id)) = (tag(&xml, "NextKeyMarker"), tag(&xml, "NextVersionIdMarker")) else {
                return Ok(out);
            };
            marker = Some((unescape(&key), id));
        }
    }
}

/// A failure worth one more try: a connection the server closed (pooled, idle), or a timeout.
/// In Lambda, a call in flight when the environment is frozen between invocations outlives
/// its timeout on the clock without having waited at all.
fn transient(e: &ureq::Error) -> bool {
    matches!(e, ureq::Error::Io(_) | ureq::Error::Timeout(_))
}

/// The versions in a ListObjectVersions answer, in its order.
fn parse_versions(xml: &str) -> Vec<Version> {
    let mut out = Vec::new();
    let mut rest = xml;
    loop {
        let v = rest.find("<Version>");
        let d = rest.find("<DeleteMarker>");
        let (start, open, close, deleted) = match (v, d) {
            (Some(v), Some(d)) if d < v => (d, "<DeleteMarker>", "</DeleteMarker>", true),
            (Some(v), _) => (v, "<Version>", "</Version>", false),
            (None, Some(d)) => (d, "<DeleteMarker>", "</DeleteMarker>", true),
            (None, None) => return out,
        };
        let body_at = start + open.len();
        let Some(end) = rest[body_at..].find(close) else {
            return out;
        };
        let item = &rest[body_at..body_at + end];
        out.push(Version {
            key: tag(item, "Key").map(|k| unescape(&k)).unwrap_or_default(),
            // Generation: Google's own name for it.
            version_id: tag(item, "VersionId")
                .or_else(|| tag(item, "Generation"))
                .unwrap_or_default(),
            last_modified: tag(item, "LastModified").unwrap_or_default(),
            latest: tag(item, "IsLatest").as_deref() == Some("true"),
            deleted,
            size: tag(item, "Size").and_then(|s| s.parse().ok()).unwrap_or(0),
        });
        rest = &rest[body_at + end + close.len()..];
    }
}

/// The text of the first element named name.
fn tag(xml: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&format!("</{name}>"))?;
    Some(xml[start..start + end].to_string())
}

fn unescape(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
        .as_ref()
        .to_vec()
}

pub(crate) fn uri_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    /// The authorization of a call, with the keys of AWS's examples, on 2013-05-24.
    fn authorization(dialect: Dialect, host: &str, region: &str, call: &Call<'_>, path: &str) -> String {
        let http = Http::new(
            Config {
                endpoint: format!("https://{host}"),
                bucket: "examplebucket".into(),
                region: region.into(),
                access_key: "AKIAIOSFODNN7EXAMPLE".into(),
                secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
                session_token: None,
            },
            dialect,
        );
        let at = "2013-05-24T00:00:00Z".parse().unwrap();
        http.sign(call, path, EMPTY_SHA256, at).pop().unwrap().1
    }

    /// An example of AWS's documentation, "GET Bucket Lifecycle".
    #[test]
    fn signs_as_aws_documents() {
        let call = Call::new(Method::Get, "").query("lifecycle=");
        let dialect = Dialect::aws("S3", Duration::ZERO);
        assert_eq!(
            authorization(dialect, "examplebucket.s3.amazonaws.com", "us-east-1", &call, "/"),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;x-amz-content-sha256;x-amz-date, \
             Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"
        );
    }

    /// The signature worked out apart from this code, by Google's documentation.
    #[test]
    fn signs_as_google_documents() {
        let call = Call::new(Method::Get, "k")
            .header("x-goog-if-generation-match", "0")
            .header("cache-control", "no-store");
        let dialect = Dialect::google("GCS", Duration::ZERO);
        assert_eq!(
            authorization(dialect, "storage.googleapis.com", "auto", &call, "/examplebucket/k"),
            "GOOG4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/auto/storage/goog4_request, \
             SignedHeaders=host;x-goog-content-sha256;x-goog-date;x-goog-if-generation-match, \
             Signature=5419132e5030940bc66d48fbe4c776f5067fef849fb36565b5b062bf21ff988c"
        );
    }

    #[test]
    fn reads_a_version_listing() {
        let xml = "<ListVersionsResult><IsTruncated>false</IsTruncated>\
            <Version><Key>db/manifest.json</Key><VersionId>v2</VersionId><IsLatest>true</IsLatest>\
            <LastModified>2026-11-14T20:00:02.000Z</LastModified><Size>120</Size></Version>\
            <DeleteMarker><Key>db/seg/a&amp;b</Key><VersionId>d1</VersionId><IsLatest>true</IsLatest>\
            <LastModified>2026-11-14T20:00:01.000Z</LastModified></DeleteMarker>\
            <Version><Key>db/manifest.json</Key><Generation>17</Generation><IsLatest>false</IsLatest>\
            <LastModified>2026-11-14T20:00:00.000Z</LastModified><Size>100</Size></Version>\
            </ListVersionsResult>";
        let v = parse_versions(xml);
        assert_eq!(v.len(), 3);
        assert_eq!(
            (v[0].version_id.as_str(), v[0].latest, v[0].deleted, v[0].size),
            ("v2", true, false, 120)
        );
        assert_eq!((v[1].key.as_str(), v[1].deleted), ("db/seg/a&b", true));
        assert_eq!((v[2].version_id.as_str(), v[2].latest), ("17", false));
    }
}
