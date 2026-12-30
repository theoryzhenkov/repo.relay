//! The helper behind `relay run`: copies a command's output to where it would
//! have gone, and tells the node about the job. Copying never waits for the node.

use std::{
    collections::VecDeque,
    fs::File,
    io::{self, BufRead, BufReader, PipeReader, Read, Write},
    os::{
        fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::net::UnixStream,
    },
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use relay::config::Config;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;

use super::{Client, Refused, Target, process, prune};

/// The wrapper's first line to the helper, once the command runs.
#[derive(Deserialize, Serialize)]
pub struct Start {
    pub url: String,
    pub session: Option<String>,
    pub id: String,
    /// The job value as it is now, without output.
    pub job: Value,
}

/// The wrapper's second line. If it never comes, the wrapper was killed.
#[derive(Clone, Deserialize, Serialize)]
pub struct End {
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub ended_at: String,
}

/// How a job ended, as far as anyone knows.
#[derive(Clone)]
enum Outcome {
    Exited(End),
    /// The wrapper was killed before it could tell.
    Lost,
}

/// One stream to copy: the pipe to read, and the stdio descriptor it goes to.
#[derive(Clone, Copy)]
pub struct Capture {
    pub to: RawFd,
    pub from: RawFd,
}

impl std::str::FromStr for Capture {
    type Err = &'static str;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let parse = |fd: &str| fd.parse().ok();
        text.split_once('=')
            .and_then(|(to, from)| {
                Some(Self {
                    to: parse(to)?,
                    from: parse(from)?,
                })
            })
            .ok_or("expected <fd>=<fd>")
    }
}

/// Where the warning goes, until it is written or it is too late for it.
type Warning = Arc<Mutex<Option<File>>>;

pub fn run(captures: &[Capture], config: Option<PathBuf>) -> Result<()> {
    // Someone may wait for the end of a descriptor the caller left open.
    process::close_all_but(&captures.iter().map(|c| c.from).collect::<Vec<_>>())?;
    let mut warning = File::from(io::stderr().as_fd().try_clone_to_owned()?);
    let config = Config::load(config.as_deref()).unwrap_or_else(|error| {
        let _ = writeln!(warning, "relay: {error:#}; using the default limits");
        Config::load(None).expect("the shipped config is valid")
    });

    let tail = Arc::new(Mutex::new(Tail::new(config.jobs.output_tail_bytes)));
    let (ended, ending) = io::pipe()?;
    let mut copies = Vec::new();
    for capture in captures {
        let to = match capture.to {
            1 => io::stdout().as_fd().try_clone_to_owned()?,
            _ => io::stderr().as_fd().try_clone_to_owned()?,
        };
        // SAFETY: the wrapper left this descriptor open for us to own.
        let from = PipeReader::from(unsafe { OwnedFd::from_raw_fd(capture.from) });
        let (ended, tail) = (ended.try_clone()?, tail.clone());
        let (drained, is_drained) = mpsc::channel();
        let copy = std::thread::spawn(move || copy(from, File::from(to), ended, drained, &tail));
        copies.push((copy, is_drained));
    }
    let mut control = BufReader::new(UnixStream::from(io::stdin().as_fd().try_clone_to_owned()?));
    process::drop_stdio()?;

    let (copies, drained): (Vec<_>, Vec<_>) = copies.into_iter().unzip();
    // Without a first line the command never started.
    if let Some(start) = line::<Start>(&mut control) {
        let warning = Warning::new(Mutex::new(Some(warning)));
        let (tell, told) = watch::channel(None);
        let late = warning.clone();
        std::thread::spawn(move || {
            let outcome = line(&mut control).map_or(Outcome::Lost, Outcome::Exited);
            drop(ending);
            for drained in drained {
                // An error means the copy is over, which is as good.
                let _ = drained.recv();
            }
            lock(&late).take();
            // The wrapper waits for this and exits.
            drop(control);
            let _ = tell.send(Some(outcome));
        });
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(publish(start, told, &tail, &warning, &config));
        lock(&warning).take();
    } else {
        drop(ending);
    }
    // Children that outlived the command may still write.
    for copy in copies {
        let _ = copy.join();
    }
    Ok(())
}

fn line<T: serde::de::DeserializeOwned>(control: &mut impl BufRead) -> Option<T> {
    let mut line = String::new();
    control.read_line(&mut line).ok()?;
    serde_json::from_str(&line).ok()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Copies until every writer has closed the pipe. When `ended` closes, it copies
/// what the command had written by then and drops `drained`. If the output
/// cannot be written any more, dropping the pipe tells the command so.
fn copy(
    mut from: PipeReader,
    mut to: File,
    ended: PipeReader,
    drained: mpsc::Sender<()>,
    tail: &Mutex<Tail>,
) -> io::Result<()> {
    let mut buffer = vec![0; 65536];
    let mut some = |from: &mut PipeReader, most: usize| {
        let most = most.min(buffer.len());
        let read = from.read(&mut buffer[..most])?;
        lock(tail).push(&buffer[..read]);
        write_all(&mut to, &buffer[..read])?;
        io::Result::Ok(read)
    };
    let source = from.as_raw_fd();
    loop {
        let wanted = [(ended.as_raw_fd(), libc::POLLIN), (source, libc::POLLIN)];
        if process::poll(wanted)?[0] {
            break;
        }
        if some(&mut from, usize::MAX)? == 0 {
            return Ok(());
        }
    }
    // A child may go on writing for ever, so this stops at what is there now.
    let mut left = process::unread(source);
    while left > 0 {
        left -= some(&mut from, left)?;
    }
    drop(drained);
    while some(&mut from, usize::MAX)? > 0 {}
    Ok(())
}

/// Like `Write::write_all`, for a descriptor that the caller may have made
/// non-blocking.
fn write_all(to: &mut File, mut bytes: &[u8]) -> io::Result<()> {
    while !bytes.is_empty() {
        match to.write(bytes) {
            Ok(written) => bytes = &bytes[written..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                process::poll([(to.as_raw_fd(), libc::POLLOUT)])?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// The last bytes of the output.
struct Tail {
    bytes: VecDeque<u8>,
    most: usize,
    /// How many bytes there were in all.
    total: u64,
}

impl Tail {
    fn new(most: usize) -> Self {
        Self {
            bytes: VecDeque::new(),
            most,
            total: 0,
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        self.total += bytes.len() as u64;
        self.bytes
            .extend(&bytes[bytes.len().saturating_sub(self.most)..]);
        let excess = self.bytes.len().saturating_sub(self.most);
        self.bytes.drain(..excess);
    }

    fn text(&self) -> String {
        let bytes: Vec<u8> = self.bytes.iter().copied().collect();
        let mut start = 0;
        if self.total > bytes.len() as u64 {
            // The cut may have left the end of a character, of at most 3 bytes.
            let is_rest = |byte: &&u8| **byte & 0b1100_0000 == 0b1000_0000;
            start = bytes.iter().take(3).take_while(is_rest).count();
        }
        String::from_utf8_lossy(&bytes[start..]).into_owned()
    }
}

struct Publisher {
    client: Client,
    start: Start,
    /// The owning session's id, once the node has told.
    session: Option<String>,
    /// How much output the published value covers.
    published: Option<u64>,
    /// The watch that tells the owner of a background job when it ends.
    watch: Option<String>,
    has_ended: bool,
}

/// Publishes the job, and once its end is published, deletes old jobs.
async fn publish(
    start: Start,
    told: watch::Receiver<Option<Outcome>>,
    tail: &Mutex<Tail>,
    warning: &Warning,
    config: &Config,
) {
    let mut publisher = Publisher::new(start);
    publisher.follow(told, tail, warning, config).await;
    if let (true, Some(session)) = (publisher.has_ended, &publisher.session) {
        // The job has ended, so nobody waits for this: the warning's channel,
        // which `--bg` waits on, closed with the command.
        let key = publisher.key(session);
        prune::prune(&publisher.client, &key, &config.jobs).await;
    }
}

impl Publisher {
    fn new(start: Start) -> Self {
        Self {
            client: Client {
                target: Target {
                    url: start.url.clone(),
                    session: start.session.clone(),
                    token: None,
                },
                state_dir: PathBuf::new(),
                keep_deliveries: true,
                other_release: Default::default(),
            },
            start,
            session: None,
            published: None,
            watch: None,
            has_ended: false,
        }
    }
}

impl Publisher {
    /// Publishes the job until its end is published, the node refuses, or
    /// `jobs.publish_retry` after the end. `told` holds the end once there is one.
    async fn follow(
        &mut self,
        mut told: watch::Receiver<Option<Outcome>>,
        tail: &Mutex<Tail>,
        warning: &Warning,
        config: &Config,
    ) {
        let limits = &config.jobs;
        let background = self.start.job["background"] == true;
        let pid = self.start.job["pid"].clone();
        let mut give_up: Option<Instant> = None;
        let mut unanswered = false;
        let mut told_release = false;
        loop {
            let end = told.borrow_and_update().clone();
            let has_ended = end.is_some();
            let (total, output) = {
                let tail = lock(tail);
                (tail.total, tail.text())
            };
            if has_ended || self.published != Some(total) {
                let step = self.step(end.as_ref(), total, &output);
                let error = match tokio::time::timeout(limits.publish_timeout, step).await {
                    Ok(Ok(())) if has_ended => break,
                    Ok(Ok(())) => None,
                    Ok(Err(error)) => Some(error),
                    Err(_) => {
                        unanswered = true;
                        Some(anyhow::anyhow!("the node does not answer"))
                    }
                };
                // Before the channel closes, which for --bg is right after this.
                if !told_release
                    && let Some(release) = self.client.other_release.get()
                    && let Some(stderr) = lock(warning).as_mut()
                {
                    let _ = writeln!(stderr, "{release}");
                    told_release = true;
                }
                let refused = error.as_ref().is_some_and(|error| error.is::<Refused>());
                if let Some(error) = error
                    && let Some(mut stderr) = lock(warning).take()
                {
                    let stop = match background {
                        true => format!("; to stop it, signal process {pid}"),
                        false => String::new(),
                    };
                    let _ = writeln!(stderr, "relay: this job is not published: {error:#}{stop}");
                }
                if background {
                    // The caller waits for the first outcome and no longer.
                    lock(warning).take();
                }
                if refused {
                    self.unwatch(limits.publish_timeout).await;
                    return;
                }
            }
            if has_ended {
                let give_up = *give_up.get_or_insert_with(|| Instant::now() + limits.publish_retry);
                if Instant::now() >= give_up {
                    return;
                }
                tokio::time::sleep(limits.publish_interval).await;
            } else {
                tokio::select! {
                    _ = told.changed() => {}
                    () = tokio::time::sleep(limits.publish_interval) => {}
                }
            }
        }
        if unanswered {
            // A write the node left unanswered can still take effect, and after the
            // last one. Writing the end again puts that right.
            tokio::time::sleep(limits.publish_interval).await;
            let end = told.borrow().clone();
            let output = lock(tail).text();
            let write = self.write(end.as_ref(), &output);
            let _ = tokio::time::timeout(limits.publish_timeout, write).await;
        }
    }
}

impl Publisher {
    fn key(&self, session: &str) -> String {
        format!("jobs/{session}/{}", self.start.id)
    }

    /// Does what is left to do to publish the job as it is now.
    async fn step(&mut self, end: Option<&Outcome>, total: u64, output: &str) -> Result<()> {
        // Before the first write, so that if a lost answer leaves a second watch,
        // both match the same end and make one delivery.
        if self.watch.is_none() && self.start.job["background"] == true {
            self.watch = Some(self.watch_end().await?);
        }
        self.write(end, output).await?;
        self.published = Some(total);
        self.has_ended = end.is_some();
        Ok(())
    }

    /// Has the node tell the owning session when the job is no longer running.
    async fn watch_end(&mut self) -> Result<String> {
        let session = self.session().await?;
        let watch = json!({
            "where": {
                "collection": "state", "key": self.key(&session), "actor": "me",
                "value.status": {"not": "running"},
            },
            "mode": "condition", "once": true,
        });
        let create = json!({"create": [watch]});
        let created = self.client.tool("watch_set", create).await?;
        let watch = created["created"][0]["watch"].as_str();
        Ok(watch.context("the node named no watch")?.to_owned())
    }

    /// Cancels the watch of a job that will never be published.
    async fn unwatch(&mut self, patience: Duration) {
        if let Some(watch) = self.watch.take() {
            let cancel = self.client.tool("watch_set", json!({"cancel": [watch]}));
            let _ = tokio::time::timeout(patience, cancel).await;
        }
    }

    async fn session(&mut self) -> Result<String> {
        if let Some(session) = &self.session {
            return Ok(session.clone());
        }
        let credential = self.start.session.as_deref();
        let credential = credential
            .ok_or_else(|| Refused("RELAY_SESSION is not set".into()))?
            .to_owned();
        let session = self.client.own_session(&credential).await?;
        self.session = Some(session.clone());
        Ok(session)
    }

    async fn write(&mut self, end: Option<&Outcome>, output: &str) -> Result<()> {
        let mut job = self.start.job.clone();
        job["output"] = json!(output);
        match end {
            None => {}
            Some(Outcome::Exited(end)) => {
                job["status"] = json!("exited");
                job["exit_code"] = json!(end.exit_code);
                job["signal"] = json!(end.signal);
                job["ended_at"] = json!(end.ended_at);
            }
            Some(Outcome::Lost) => job["status"] = json!("lost"),
        }
        let session = self.session().await?;
        let key = self.key(&session);
        let summary = self.summary(end);
        let write = json!({"key": key, "value": job, "summary": summary});
        self.client.tool("state_set", write).await?;
        Ok(())
    }

    fn summary(&self, end: Option<&Outcome>) -> String {
        let status = match end {
            None => "is running".into(),
            Some(Outcome::Lost) => "is lost: its wrapper was killed".into(),
            Some(Outcome::Exited(End {
                signal: Some(signal),
                ..
            })) => format!("was ended by signal {signal}"),
            Some(Outcome::Exited(End { exit_code, .. })) => {
                format!("exited with {}", exit_code.unwrap_or_default())
            }
        };
        format!("job {} {status}", self.start.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // @special: docs/jobs/L1-jobs#value job-fields
    #[test]
    fn the_tail_is_whole_characters_from_the_last_bytes() {
        let mut tail = Tail::new(4);
        tail.push("aé".as_bytes());
        assert_eq!(tail.text(), "aé");
        tail.push("öü".as_bytes());
        assert_eq!(tail.text(), "öü");
        tail.push(b"x");
        assert_eq!(tail.text(), "üx");
        tail.push(b"0123456789");
        assert_eq!((tail.text().as_str(), tail.total), ("6789", 18));
        tail.push(b"\xff\x00");
        assert_eq!(tail.text(), "89\u{fffd}\0");
    }
}
