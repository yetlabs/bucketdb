//! The bucket a database lives in, as the rest of bucketdb sees it: [`Bucket`], and
//! the clouds that implement it. The address says which: `s3://` ([`crate::s3`], and
//! MinIO and the like by endpoint), `r2://` ([`crate::r2`]), `gs://` ([`crate::gcs`]).
//!
//! What a commit asks of a cloud is a PUT that lands only over the version it read,
//! whole or not at all, and a GET that sees it from then on. How that is asked, and
//! what else a cloud wants, is its implementation's business.

use crate::{gcs, r2, s3};
use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// One bucket.
pub trait Bucket: fmt::Debug + Send + Sync {
    /// Its address, `s3://name`, to which a database's path is added.
    fn url(&self) -> String;

    /// GET a key, or bytes start..start+len of it; [`Get::NotModified`] when its tag
    /// is still the one given.
    ///
    /// # Errors
    ///
    /// On network errors, or a refusal.
    fn get(&self, key: &str, range: Option<(u64, u64)>, unless: Option<&str>) -> io::Result<Get>;

    /// PUT a key when cond holds.
    ///
    /// # Errors
    ///
    /// On network errors, or a refusal other than of the condition.
    fn put(&self, key: &str, body: &[u8], cond: Cond<'_>) -> io::Result<Put>;

    /// DELETE a key; one that is not there is fine.
    ///
    /// # Errors
    ///
    /// On network errors, or a refusal.
    fn delete(&self, key: &str) -> io::Result<()>;

    /// Creates the bucket; one that is already there is fine.
    ///
    /// # Errors
    ///
    /// On network errors, or a refusal.
    fn create(&self) -> io::Result<()>;

    /// Turns the bucket's versioning on: it keeps what is overwritten or deleted,
    /// each commit a version to go back to (past.rs).
    ///
    /// # Errors
    ///
    /// On network errors, a refusal, or a cloud that keeps no versions.
    fn enable_versioning(&self) -> io::Result<()>;

    /// Every version of the keys under prefix, deletions too where the cloud lists them.
    ///
    /// # Errors
    ///
    /// On network errors, a refusal, or a cloud that keeps no versions.
    fn versions(&self, prefix: &str) -> io::Result<Vec<Version>>;

    /// GETs one version of a key, whole or bytes start..start+len of it.
    ///
    /// # Errors
    ///
    /// On network errors, a refusal, or a cloud that keeps no versions.
    fn get_version(&self, key: &str, version_id: &str, range: Option<(u64, u64)>) -> io::Result<Get>;

    /// What it has cost so far.
    fn stats(&self) -> &Stats;
}

#[derive(Debug)]
pub enum Get {
    /// The etag names this version of the key, for a later [`Cond::IfMatch`] or GET. Only
    /// the implementation that gave it reads what is in it.
    Found {
        body: Vec<u8>,
        etag: String,
    },
    NotModified,
    NotFound,
}

#[derive(Debug, Clone, Copy)]
pub enum Cond<'a> {
    None,
    /// Only over the version of this etag.
    IfMatch(&'a str),
    /// Only where there is none.
    IfNoneMatch,
}

#[derive(Debug)]
pub enum Put {
    Done {
        etag: String,
    },
    /// resent: the first try got no answer, so it may be the one that landed.
    PreconditionFailed {
        resent: bool,
    },
}

/// One version of a key, as a versioned bucket lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub key: String,
    pub version_id: String,
    /// When it was written (or deleted): RFC 3339.
    pub last_modified: String,
    pub latest: bool,
    /// A deletion: the key had no object from then on.
    pub deleted: bool,
    pub size: u64,
}

/// Counters for the log: what the bucket costs.
#[derive(Debug, Default)]
pub struct Stats {
    pub gets: AtomicU64,
    pub get_bytes: AtomicU64,
    pub puts: AtomicU64,
    pub put_bytes: AtomicU64,
    /// Answers that asked to slow down, each waited out.
    pub throttled: AtomicU64,
}

impl Stats {
    /// GETs and PUTs so far.
    pub fn requests(&self) -> u64 {
        self.gets.load(Ordering::Relaxed) + self.puts.load(Ordering::Relaxed)
    }
}

impl fmt::Display for Stats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = |c: &AtomicU64| c.load(Ordering::Relaxed);
        write!(
            f,
            "{} GET ({:.1} MB), {} PUT ({:.1} MB)",
            n(&self.gets),
            n(&self.get_bytes) as f64 / 1e6,
            n(&self.puts),
            n(&self.put_bytes) as f64 / 1e6
        )?;
        match n(&self.throttled) {
            0 => Ok(()),
            t => write!(f, ", told {t} times to slow down"),
        }
    }
}

/// The clouds an address may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cloud {
    S3,
    R2,
    Gcs,
}

impl Cloud {
    const ALL: [Cloud; 3] = [Cloud::S3, Cloud::R2, Cloud::Gcs];

    pub fn scheme(self) -> &'static str {
        match self {
            Cloud::S3 => "s3",
            Cloud::R2 => "r2",
            Cloud::Gcs => "gs",
        }
    }

    /// The cloud of an address, and what follows its `://`.
    pub fn of(url: &str) -> Option<(Cloud, &str)> {
        let (scheme, rest) = url.split_once("://")?;
        let cloud = Cloud::ALL.into_iter().find(|c| c.scheme() == scheme)?;
        Some((cloud, rest))
    }

    /// The cloud behind an `s3://` address whose endpoint is another's: each has a
    /// compatible API, that differs where a commit would be lost by it.
    fn behind(endpoint: &str) -> Cloud {
        let host = endpoint.split_once("://").map_or(endpoint, |(_, h)| h);
        let host = host.split(['/', ':']).next().unwrap_or_default().to_ascii_lowercase();
        if host.ends_with(".r2.cloudflarestorage.com") {
            Cloud::R2
        } else if host.ends_with(".googleapis.com") {
            Cloud::Gcs
        } else {
            Cloud::S3
        }
    }

    /// The bucket called name, configured from the environment.
    ///
    /// # Errors
    ///
    /// When the credentials, or the account, are not set.
    pub fn open(self, name: &str) -> io::Result<Arc<dyn Bucket>> {
        let cloud = match (self, var("BUCKETDB_S3_ENDPOINT")) {
            (Cloud::S3, Some(endpoint)) => Cloud::behind(&endpoint),
            _ => self,
        };
        Ok(match cloud {
            Cloud::S3 => Arc::new(s3::S3::from_env(name)?),
            Cloud::R2 => Arc::new(r2::R2::from_env(name)?),
            Cloud::Gcs => Arc::new(gcs::Gcs::from_env(name)?),
        })
    }
}

/// Where a bucket is, and the keys to it.
#[derive(Clone)]
pub struct Config {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Config({}/{}, its keys left out)", self.endpoint, self.bucket)
    }
}

impl Config {
    /// The keys come from `<prefix>_ACCESS_KEY_ID`, `<prefix>_SECRET_ACCESS_KEY` and
    /// `<prefix>_SESSION_TOKEN`; from AWS's when the first is not set.
    pub(crate) fn from_env(prefix: &str, bucket: &str, endpoint: &str, region: &str) -> io::Result<Config> {
        let own = var(&format!("{prefix}_ACCESS_KEY_ID")).is_some();
        let from = if own { prefix } else { "AWS" };
        let need =
            |k: &str| var(&format!("{from}_{k}")).ok_or_else(|| io::Error::other(format!("{prefix}_{k} is not set")));
        Ok(Config {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key: need("ACCESS_KEY_ID")?,
            secret_key: need("SECRET_ACCESS_KEY")?,
            session_token: var(&format!("{from}_SESSION_TOKEN")),
        })
    }
}

/// A variable of the environment, unset when empty.
pub(crate) fn var(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

#[cfg(test)]
mod tests {
    use super::Cloud;

    #[test]
    fn an_endpoint_says_whose_it_is() {
        for (endpoint, cloud) in [
            ("https://s3.us-east-1.amazonaws.com", Cloud::S3),
            ("http://127.0.0.1:9100", Cloud::S3),
            ("https://abc.r2.cloudflarestorage.com", Cloud::R2),
            ("https://abc.eu.r2.cloudflarestorage.com/", Cloud::R2),
            ("https://storage.googleapis.com", Cloud::Gcs),
            ("https://storage.googleapis.com.example.org", Cloud::S3),
        ] {
            assert_eq!(Cloud::behind(endpoint), cloud, "{endpoint}");
        }
    }
}
