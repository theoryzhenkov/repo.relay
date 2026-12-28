//! Deletes old finished jobs, which would otherwise stay as state for ever.

use std::time::Duration;

use relay::config::Jobs;
use serde_json::{Value, json};

use super::{Client, process, run};

/// What the decision needs to know about a job.
struct Job {
    /// The state key.
    key: String,
    /// The id of the key's current value.
    rev: String,
    /// Time since the key last changed.
    age: Duration,
    /// Length of the value as JSON.
    bytes: usize,
    kind: Kind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    /// May still be running: neither counts nor goes.
    Running,
    /// Says it is running, but on this host before its last boot. Another machine
    /// could have the same host name, so only age tells that it is over.
    EarlierBoot,
    Finished,
    /// The job whose end was just published: counts but stays.
    JustEnded,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Why {
    Age,
    Bytes,
}

/// The job to delete next, if any: one older than `keep`, or else the oldest
/// finished one while the values take more than `keep_bytes`.
fn next_to_delete(jobs: &[Job], keep: Duration, keep_bytes: usize) -> Option<(usize, Why)> {
    let oldest = |kinds: &[Kind]| {
        let jobs = jobs.iter().enumerate();
        let jobs = jobs.filter(|(_, job)| kinds.contains(&job.kind));
        jobs.max_by_key(|(_, job)| job.age)
    };
    if let Some((at, job)) = oldest(&[Kind::Finished, Kind::EarlierBoot])
        && job.age > keep
    {
        return Some((at, Why::Age));
    }
    let counts = |job: &&Job| matches!(job.kind, Kind::Finished | Kind::JustEnded);
    let bytes: usize = jobs.iter().filter(counts).map(|job| job.bytes).sum();
    let (at, _) = oldest(&[Kind::Finished])?;
    (bytes > keep_bytes).then_some((at, Why::Bytes))
}

/// What a job that is not the one that just ended is, seen from this machine.
fn kind_of(job: &Value, boot: Option<&str>, host: Option<&str>) -> Kind {
    if job["status"] != "running" {
        return Kind::Finished;
    }
    let is_here = host.is_some() && job["host"].as_str() == host;
    match (is_here, boot, job["boot"].as_str()) {
        (true, Some(boot), Some(theirs)) if boot != theirs => Kind::EarlierBoot,
        (true, Some(_), Some(_)) if run::is_lost(job) => Kind::Finished,
        _ => Kind::Running,
    }
}

/// The jobs in a `state_observe` result. Values that are no job are left alone.
fn jobs_in(read: &Value, just_ended: &str, now: chrono::DateTime<chrono::Utc>) -> Vec<Job> {
    let boot = process::boot();
    let host = hostname::get().ok();
    let host = host.map(|host| host.to_string_lossy().into_owned());
    let job = |entry: &Value| {
        let (key, value) = (entry["key"].as_str()?, &entry["value"]);
        value["status"].as_str()?;
        let time = chrono::DateTime::parse_from_rfc3339(entry["time"].as_str()?).ok()?;
        Some(Job {
            key: key.to_owned(),
            rev: entry["id"].as_str()?.to_owned(),
            age: (now - time.to_utc()).to_std().unwrap_or_default(),
            bytes: value.to_string().len(),
            kind: match key == just_ended {
                true => Kind::JustEnded,
                false => kind_of(value, boot.as_deref(), host.as_deref()),
            },
        })
    };
    let entries = read["values"].as_array().into_iter().flatten();
    entries.filter_map(job).collect()
}

/// Deletes what is due after the job under `just_ended` ended. Nobody waits for
/// it and nobody is told when it fails.
pub(super) async fn prune(client: &Client, just_ended: &str, limits: &Jobs) {
    let call = async |tool, args| {
        tokio::time::timeout(limits.publish_timeout, client.tool(tool, args))
            .await
            .ok()?
            .ok()
    };
    let every_job = json!({"where": {"key": {"matches": "jobs/.*"}}});
    let Some(read) = call("state_observe", every_job).await else {
        return;
    };
    let mut jobs = jobs_in(&read, just_ended, chrono::Utc::now());
    while let Some((at, why)) = next_to_delete(&jobs, limits.keep, limits.keep_bytes) {
        // Gone from the list even if the delete fails: a job this session cannot
        // write does not count, and one that changed meanwhile is left alone.
        let job = jobs.swap_remove(at);
        let id = job.key.rsplit('/').next().unwrap_or_default();
        let limit = match why {
            Why::Age => "is older than jobs.keep",
            Why::Bytes => "is beyond jobs.keep_bytes",
        };
        let delete = json!({
            "key": job.key, "delete": true, "expected_rev": job.rev,
            "summary": format!("job {id} {limit}"),
        });
        call("state_set", delete).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEEP: Duration = Duration::from_secs(100);

    fn job(key: &str, age: u64, bytes: usize, kind: Kind) -> Job {
        Job {
            key: key.into(),
            rev: String::new(),
            age: Duration::from_secs(age),
            bytes,
            kind,
        }
    }

    /// Every deletion in order, if each succeeds.
    fn deleted(mut jobs: Vec<Job>, keep_bytes: usize) -> Vec<(String, Why)> {
        let mut deleted = Vec::new();
        while let Some((at, why)) = next_to_delete(&jobs, KEEP, keep_bytes) {
            deleted.push((jobs.remove(at).key, why));
        }
        deleted
    }

    fn named(expected: &[(&str, Why)]) -> Vec<(String, Why)> {
        expected
            .iter()
            .map(|(key, why)| ((*key).to_owned(), *why))
            .collect()
    }

    // @special: docs/jobs/L1-jobs#run run-prune
    #[test]
    fn jobs_go_by_age_and_then_the_oldest_until_the_rest_fit() {
        let jobs = || {
            vec![
                job("new", 1, 10, Kind::Finished),
                job("ancient", 300, 10, Kind::Finished),
                job("older", 50, 10, Kind::Finished),
                job("old", 101, 10, Kind::Finished),
                job("limit", 100, 10, Kind::Finished),
            ]
        };
        let by_age = [("ancient", Why::Age), ("old", Why::Age)];
        assert_eq!(deleted(jobs(), 30), named(&by_age));
        let both = [by_age[0], by_age[1], ("limit", Why::Bytes)];
        assert_eq!(deleted(jobs(), 29), named(&both));
        assert_eq!(deleted(jobs(), 0).len(), 5);
    }

    // @special: docs/jobs/L1-jobs#run run-prune-running
    #[test]
    fn running_jobs_neither_count_nor_go_and_the_one_just_ended_stays() {
        let jobs = vec![
            job("running", 900, 1000, Kind::Running),
            job("just", 900, 10, Kind::JustEnded),
            job("a", 2, 10, Kind::Finished),
            job("b", 1, 10, Kind::Finished),
        ];
        // The job that just ended takes room, so only one other fits.
        assert_eq!(deleted(jobs, 20), named(&[("a", Why::Bytes)]));
        let alone = vec![job("just", 900, 10, Kind::JustEnded)];
        assert_eq!(deleted(alone, 0), []);
    }

    // @special: docs/jobs/L1-jobs#run run-prune-running
    #[test]
    fn a_job_from_an_earlier_boot_goes_by_age_only() {
        let jobs = vec![
            job("recent", 90, 1000, Kind::EarlierBoot),
            job("ancient", 101, 1000, Kind::EarlierBoot),
            job("a", 1, 10, Kind::Finished),
        ];
        assert_eq!(deleted(jobs, 10), named(&[("ancient", Why::Age)]));
    }

    // @special: docs/jobs/L1-jobs#run run-prune-running
    #[test]
    fn a_running_job_is_finished_only_if_its_wrapper_is_certainly_gone() {
        let boot = process::boot().unwrap();
        let pid = std::process::id();
        let alive = json!(process::started(pid as i32));
        let kind = |boot_then: &str, host: &str, pid_started: &Value| {
            let job = json!({
                "status": "running", "boot": boot_then, "host": host,
                "pid": pid, "pid_started": pid_started,
            });
            kind_of(&job, Some(&boot), Some("here"))
        };
        let gone = json!("earlier");
        assert_eq!(kind(&boot, "here", &alive), Kind::Running);
        assert_eq!(kind(&boot, "here", &gone), Kind::Finished);
        // A container can share the boot, but its processes cannot be seen here.
        assert_eq!(kind(&boot, "container", &gone), Kind::Running);
        assert_eq!(kind("before", "here", &alive), Kind::EarlierBoot);
        assert_eq!(kind("before", "far", &gone), Kind::Running);
        let bare = json!({"status": "running", "host": "here"});
        assert_eq!(kind_of(&bare, Some(&boot), Some("here")), Kind::Running);
    }
}
