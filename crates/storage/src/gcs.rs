//! Google Cloud Storage, by its XML API and HMAC keys.
//!
//! - If-Match is documented for reads only: over a PUT, two commits could both land. The
//!   condition of a write is the object's generation, `x-goog-if-generation-match` (0:
//!   there is none), so a version's tag here is its generation and its ETag, which a
//!   read's condition still takes.
//! - A key takes one write a second, and more get 429: commits wait, as over R2.
//! - A version of an object is a generation. Its deletion is not listed.
//! - A bucket belongs to a project, which a service account's key does not name.
//! - What anyone may read is cached for an hour unless told: every PUT says no-store.

use crate::bucket::{Bucket, Cond, Config, Get, Put, Stats, Version, var};
use crate::http::{Answer, Call, Dialect, Http, Method, uri_encode};
use std::io;
use std::time::Duration;

const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Debug)]
pub struct Gcs {
    http: Http,
    /// Whose a bucket made here is.
    project: Option<String>,
}

impl Gcs {
    pub fn new(cfg: Config, project: Option<String>) -> Gcs {
        Gcs {
            http: Http::new(cfg, Dialect::google("GCS", PATIENCE)),
            project,
        }
    }

    /// The bucket called name, with the HMAC key `GCS_ACCESS_KEY_ID` and
    /// `GCS_SECRET_ACCESS_KEY` (or in AWS's variables), and `GOOGLE_CLOUD_PROJECT` for one
    /// to be created. `BUCKETDB_GCS_ENDPOINT` is for a regional endpoint.
    ///
    /// # Errors
    ///
    /// When the credentials are not set.
    pub fn from_env(name: &str) -> io::Result<Gcs> {
        let endpoint = var("BUCKETDB_GCS_ENDPOINT").unwrap_or_else(|| "https://storage.googleapis.com".into());
        let mut cfg = Config::from_env("GCS", name, &endpoint, "auto")?;
        cfg.session_token = None; // AWS's, if any: an HMAC key has none.
        Ok(Gcs::new(cfg, var("GOOGLE_CLOUD_PROJECT")))
    }
}

/// `<generation> <etag>`.
fn tag(answer: &Answer) -> io::Result<String> {
    match answer.header("x-goog-generation") {
        g if g.is_empty() => Err(io::Error::other("GCS: an answer without x-goog-generation")),
        g => Ok(format!("{g} {}", answer.header("etag"))),
    }
}

impl Bucket for Gcs {
    fn url(&self) -> String {
        format!("gs://{}", self.http.cfg.bucket)
    }

    fn get(&self, key: &str, range: Option<(u64, u64)>, unless: Option<&str>) -> io::Result<Get> {
        let mut call = Call::new(Method::Get, key).range(range);
        if let Some((_, etag)) = unless.and_then(|t| t.split_once(' ')) {
            call = call.header("if-none-match", etag);
        }
        self.http.found(key, self.http.send(&call)?, tag)
    }

    fn put(&self, key: &str, body: &[u8], cond: Cond<'_>) -> io::Result<Put> {
        let generation = match cond {
            Cond::None => None,
            Cond::IfNoneMatch => Some("0"),
            Cond::IfMatch(tag) => match tag.split_once(' ') {
                Some((g, _)) if g != "0" => Some(g),
                _ => return Err(io::Error::other(format!("GCS PUT {key}: {tag:?} names no generation"))),
            },
        };
        let mut call = Call::new(Method::Put, key)
            .body(body)
            .header("cache-control", "no-store");
        if let Some(g) = generation {
            call = call.header("x-goog-if-generation-match", g);
        }
        self.http.written(key, &self.http.send(&call)?, tag)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        self.http.delete(key)
    }

    fn create(&self) -> io::Result<()> {
        // With no project to make it in, it has to be there: the first write tells.
        let Some(project) = &self.project else {
            return Ok(());
        };
        let call = Call::new(Method::Put, "").header("x-goog-project-id", project);
        let answer = self.http.send(&call)?;
        match answer.status {
            // 403: a key for objects only.
            200 | 409 | 403 => Ok(()),
            _ => Err(self.http.refused("PUT bucket", &self.http.cfg.bucket, &answer)),
        }
    }

    fn enable_versioning(&self) -> io::Result<()> {
        self.http.enable_versioning()
    }

    fn versions(&self, prefix: &str) -> io::Result<Vec<Version>> {
        // Without it, the listing goes on by names of Google's own.
        self.http
            .versions(prefix, Some(("x-goog-interop-list-objects-format", "enabled")))
    }

    fn get_version(&self, key: &str, version_id: &str, range: Option<(u64, u64)>) -> io::Result<Get> {
        let query = format!("generation={}", uri_encode(version_id));
        let call = Call::new(Method::Get, key).query(&query).range(range);
        self.http.found(key, self.http.send(&call)?, tag)
    }

    fn stats(&self) -> &Stats {
        &self.http.stats
    }
}
