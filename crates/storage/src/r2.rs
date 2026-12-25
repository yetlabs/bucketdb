//! Cloudflare R2: S3's API, conditional PUTs included, with these differences.
//!
//! - A key takes one write a second, and more get 429: the manifest is written at every
//!   commit, so commits wait for their turn. R2 suits a database read much and written
//!   little.
//! - It keeps no versions of an object: a database has no past there.
//! - A token may be for the objects of one bucket, and refused the bucket's creation.

use crate::bucket::{Bucket, Cond, Config, Get, Put, Stats, Version, var};
use crate::http::Dialect;
use crate::s3::S3;
use std::io;
use std::time::Duration;

/// How long a call goes on being told to slow down.
const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Debug)]
pub struct R2 {
    s3: S3,
}

impl R2 {
    pub fn new(cfg: Config) -> R2 {
        R2 {
            s3: S3::speaking(cfg, Dialect::aws("R2", PATIENCE)),
        }
    }

    /// The bucket called name, of the account `R2_ACCOUNT_ID` or at `BUCKETDB_R2_ENDPOINT`
    /// (a jurisdiction's), with `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY`, or AWS's.
    ///
    /// # Errors
    ///
    /// When the account or the credentials are not set.
    pub fn from_env(name: &str) -> io::Result<R2> {
        let endpoint = var("BUCKETDB_R2_ENDPOINT")
            .or_else(|| var("R2_ACCOUNT_ID").map(|id| format!("https://{id}.r2.cloudflarestorage.com")))
            // s3:// brought here by this endpoint.
            .or_else(|| var("BUCKETDB_S3_ENDPOINT").filter(|e| e.contains(".r2.cloudflarestorage.com")))
            .ok_or_else(|| io::Error::other("R2_ACCOUNT_ID is not set (nor BUCKETDB_R2_ENDPOINT)"))?;
        Ok(R2::new(Config::from_env("R2", name, &endpoint, "auto")?))
    }

    fn no_versions<T>(&self) -> io::Result<T> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("{}: R2 keeps no versions of an object", self.url()),
        ))
    }
}

impl Bucket for R2 {
    fn url(&self) -> String {
        format!("r2://{}", self.s3.name())
    }

    fn get(&self, key: &str, range: Option<(u64, u64)>, unless: Option<&str>) -> io::Result<Get> {
        self.s3.get(key, range, unless)
    }

    fn put(&self, key: &str, body: &[u8], cond: Cond<'_>) -> io::Result<Put> {
        self.s3.put(key, body, cond)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        self.s3.delete(key)
    }

    fn create(&self) -> io::Result<()> {
        let answer = self.s3.put_bucket()?;
        match answer.status {
            // 403: a token for objects only. Without the bucket, the first write says so.
            200 | 409 | 403 => Ok(()),
            _ => Err(self.s3.refused("PUT bucket", &answer)),
        }
    }

    fn enable_versioning(&self) -> io::Result<()> {
        self.no_versions()
    }

    fn versions(&self, _: &str) -> io::Result<Vec<Version>> {
        self.no_versions()
    }

    fn get_version(&self, _: &str, _: &str, _: Option<(u64, u64)>) -> io::Result<Get> {
        self.no_versions()
    }

    fn stats(&self) -> &Stats {
        self.s3.stats()
    }
}
