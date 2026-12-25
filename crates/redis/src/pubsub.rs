//! PUBLISH and SUBSCRIBE, between the connections of one sidecar: a message goes to
//! who is listening now and is kept nowhere, so it never touches the bucket, nor
//! another sidecar.

use crate::keys::glob;
use crate::resp::Reply;
use std::collections::{BTreeSet, HashMap};
use std::io::{self, BufWriter, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A connection's writer: its own thread answers on it, another delivers messages.
pub(crate) type Out = Arc<Mutex<BufWriter<TcpStream>>>;

/// Messages kept for a subscriber that reads slower than they come; past that it is
/// disconnected, as Redis does.
const BACKLOG: usize = 10_000;

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
struct Subscriber {
    channels: BTreeSet<Vec<u8>>,
    patterns: BTreeSet<Vec<u8>>,
    to: SyncSender<Reply>,
    stream: TcpStream,
}

impl Subscriber {
    fn count(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }
}

#[derive(Debug, Default)]
pub(crate) struct Hub(Mutex<HashMap<i64, Subscriber>>);

fn bulk(b: &[u8]) -> Reply {
    Reply::Bulk(b.to_vec())
}

fn deliver(messages: &Receiver<Reply>, out: &Out) -> io::Result<()> {
    while let Ok(m) = messages.recv() {
        let mut w = lock(out);
        m.write(&mut *w)?;
        // Those that wait already go out together.
        while let Ok(m) = messages.try_recv() {
            m.write(&mut *w)?;
        }
        w.flush()?;
    }
    Ok(())
}

impl Hub {
    /// SUBSCRIBE and PSUBSCRIBE: a reply for each channel, written before any message
    /// of it can be.
    ///
    /// # Errors
    ///
    /// When the client is gone.
    pub fn subscribe(&self, id: i64, name: &str, args: &[Vec<u8>], out: &Out) -> io::Result<()> {
        let mut w = lock(out);
        let mut subs = lock(&self.0);
        let sub = match subs.entry(id) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let (to, messages) = sync_channel(BACKLOG);
                let theirs = out.clone();
                std::thread::spawn(move || deliver(&messages, &theirs));
                e.insert(Subscriber {
                    channels: BTreeSet::new(),
                    patterns: BTreeSet::new(),
                    to,
                    stream: w.get_ref().try_clone()?,
                })
            }
        };
        let kind = name.to_ascii_lowercase();
        let mut replies = Vec::with_capacity(args.len());
        for a in args {
            if name == "PSUBSCRIBE" {
                sub.patterns.insert(a.clone());
            } else {
                sub.channels.insert(a.clone());
            }
            replies.push(Reply::Array(vec![
                bulk(kind.as_bytes()),
                bulk(a),
                Reply::Int(sub.count() as i64),
            ]));
        }
        drop(subs);
        replies.iter().try_for_each(|r| r.write(&mut *w))
    }

    /// UNSUBSCRIBE and PUNSUBSCRIBE, of those named or of all.
    ///
    /// # Errors
    ///
    /// When the client is gone.
    pub fn unsubscribe(&self, id: i64, name: &str, args: &[Vec<u8>], out: &Out) -> io::Result<()> {
        let mut w = lock(out);
        let mut subs = lock(&self.0);
        let mut sub = subs.get_mut(&id);
        let kind = name.to_ascii_lowercase();
        let all: Vec<Vec<u8>> = match &sub {
            Some(s) if name == "PUNSUBSCRIBE" => s.patterns.iter().cloned().collect(),
            Some(s) => s.channels.iter().cloned().collect(),
            None => vec![],
        };
        let names = if args.is_empty() { &all[..] } else { args };
        let mut replies = Vec::new();
        for a in names {
            if let Some(s) = &mut sub {
                if name == "PUNSUBSCRIBE" {
                    s.patterns.remove(a);
                } else {
                    s.channels.remove(a);
                }
            }
            let left = sub.as_ref().map_or(0, |s| s.count());
            replies.push(Reply::Array(vec![
                bulk(kind.as_bytes()),
                bulk(a),
                Reply::Int(left as i64),
            ]));
        }
        if replies.is_empty() {
            let left = sub.as_ref().map_or(0, |s| s.count());
            replies.push(Reply::Array(vec![
                bulk(kind.as_bytes()),
                Reply::Nil,
                Reply::Int(left as i64),
            ]));
        }
        drop(subs);
        replies.iter().try_for_each(|r| r.write(&mut *w))
    }

    /// Whether the connection listens to anything.
    pub fn listening(&self, id: i64) -> bool {
        lock(&self.0).get(&id).is_some_and(|s| s.count() > 0)
    }

    /// Forgets a connection: its delivering thread ends with it.
    pub fn leave(&self, id: i64) {
        lock(&self.0).remove(&id);
    }

    /// PUBLISH: how many got it.
    pub fn publish(&self, channel: &[u8], message: &[u8]) -> Reply {
        let mut got = 0;
        lock(&self.0).retain(|_, s| {
            let mut out = Vec::new();
            if s.channels.contains(channel) {
                out.push(Reply::Array(vec![bulk(b"message"), bulk(channel), bulk(message)]));
            }
            for p in s.patterns.iter().filter(|p| glob(p, channel)) {
                out.push(Reply::Array(vec![
                    bulk(b"pmessage"),
                    bulk(p),
                    bulk(channel),
                    bulk(message),
                ]));
            }
            for m in out {
                match s.to.try_send(m) {
                    Ok(()) => got += 1,
                    Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                        let _ = s.stream.shutdown(Shutdown::Both);
                        return false;
                    }
                }
            }
            true
        });
        Reply::Int(got)
    }

    /// PUBSUB CHANNELS [pattern], NUMSUB [channel ...], NUMPAT.
    pub fn pubsub(&self, args: &[Vec<u8>]) -> Reply {
        let subs = lock(&self.0);
        let sub = args
            .first()
            .map(|a| String::from_utf8_lossy(a).to_ascii_uppercase())
            .unwrap_or_default();
        match (sub.as_str(), args.get(1..).unwrap_or_default()) {
            ("CHANNELS", rest) if rest.len() <= 1 => {
                let names: BTreeSet<&Vec<u8>> = subs.values().flat_map(|s| &s.channels).collect();
                Reply::Array(
                    names
                        .into_iter()
                        .filter(|n| rest.first().is_none_or(|p| glob(p, n)))
                        .map(|n| bulk(n))
                        .collect(),
                )
            }
            ("NUMSUB", names) => Reply::Array(
                names
                    .iter()
                    .flat_map(|n| {
                        let count = subs.values().filter(|s| s.channels.contains(n)).count();
                        [bulk(n), Reply::Int(count as i64)]
                    })
                    .collect(),
            ),
            ("NUMPAT", []) => {
                let patterns: BTreeSet<&Vec<u8>> = subs.values().flat_map(|s| &s.patterns).collect();
                Reply::Int(patterns.len() as i64)
            }
            _ => Reply::err("ERR unknown subcommand or wrong number of arguments for 'pubsub' command"),
        }
    }
}
