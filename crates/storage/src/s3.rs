//! Amazon S3, and what speaks as it does (MinIO, Ceph...), set by endpoint: a commit's
//! condition is If-Match on the ETag.

use crate::bucket::{Bucket, Cond, Config, Get, Put, Stats, Version, var};
use crate::http::{Answer, Call, Dialect, Http, Method, uri_encode};
use std::io;
use std::time::Duration;

#[derive(Debug)]
pub struct S3 {
    http: Http,
}

impl S3 {
    pub fn new(cfg: Config) -> S3 {
        // S3 takes thousands of writes a second to a prefix, and says 503 past that.
        S3::speaking(cfg, Dialect::aws("S3", Duration::ZERO))
    }

    /// For a cloud whose API is S3's but for what its own module says.
    pub(crate) fn speaking(cfg: Config, dialect: Dialect) -> S3 {
        S3 {
            http: Http::new(cfg, dialect),
        }
    }

    /// The bucket called name, from `BUCKETDB_S3_ENDPOINT`, `BUCKETDB_S3_REGION` and the
    /// usual `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`.
    ///
    /// # Errors
    ///
    /// When the credentials are not set.
    pub fn from_env(name: &str) -> io::Result<S3> {
        let region = var("BUCKETDB_S3_REGION")
            .or_else(|| var("AWS_REGION"))
            .unwrap_or_else(|| "us-east-1".into());
        let endpoint = var("BUCKETDB_S3_ENDPOINT").unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
        Ok(S3::new(Config::from_env("AWS", name, &endpoint, &region)?))
    }

    /// PUTs the bucket itself: the status is the caller's to read.
    pub(crate) fn put_bucket(&self) -> io::Result<Answer> {
        // Outside us-east-1, S3 wants the region in the body, and answers a request
        // without it with 400 even for a bucket that exists.
        let region = &self.http.cfg.region;
        let body = if matches!(region.as_str(), "us-east-1" | "auto") {
            String::new()
        } else {
            format!(
                "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <LocationConstraint>{region}</LocationConstraint></CreateBucketConfiguration>"
            )
        };
        self.http.send(&Call::new(Method::Put, "").body(body.as_bytes()))
    }

    pub(crate) fn refused(&self, what: &str, answer: &Answer) -> io::Error {
        self.http.refused(what, &self.http.cfg.bucket, answer)
    }

    pub(crate) fn name(&self) -> &str {
        &self.http.cfg.bucket
    }
}

#[allow(clippy::unnecessary_wraps)] // Http's callers may find none.
fn etag(answer: &Answer) -> io::Result<String> {
    Ok(answer.header("etag"))
}

impl Bucket for S3 {
    fn url(&self) -> String {
        format!("s3://{}", self.name())
    }

    fn get(&self, key: &str, range: Option<(u64, u64)>, unless: Option<&str>) -> io::Result<Get> {
        let mut call = Call::new(Method::Get, key).range(range);
        if let Some(etag) = unless {
            call = call.header("if-none-match", etag);
        }
        self.http.found(key, self.http.send(&call)?, etag)
    }

    fn put(&self, key: &str, body: &[u8], cond: Cond<'_>) -> io::Result<Put> {
        let call = Call::new(Method::Put, key).body(body);
        let call = match cond {
            Cond::None => call,
            Cond::IfMatch(etag) => call.header("if-match", etag),
            Cond::IfNoneMatch => call.header("if-none-match", "*"),
        };
        self.http.written(key, &self.http.send(&call)?, etag)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        self.http.delete(key)
    }

    fn create(&self) -> io::Result<()> {
        let answer = self.put_bucket()?;
        match answer.status {
            200 | 409 => Ok(()),
            _ => Err(self.refused("PUT bucket", &answer)),
        }
    }

    fn enable_versioning(&self) -> io::Result<()> {
        self.http.enable_versioning()
    }

    fn versions(&self, prefix: &str) -> io::Result<Vec<Version>> {
        self.http.versions(prefix, None)
    }

    fn get_version(&self, key: &str, version_id: &str, range: Option<(u64, u64)>) -> io::Result<Get> {
        let query = format!("versionId={}", uri_encode(version_id));
        let call = Call::new(Method::Get, key).query(&query).range(range);
        self.http.found(key, self.http.send(&call)?, etag)
    }

    fn stats(&self) -> &Stats {
        &self.http.stats
    }
}
