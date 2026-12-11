//! Crash injection: a client exits at a precise step of its commit, so every step can be
//! tested hundreds of times. A process exit is the honest model of a client machine dying.
use std::io::Write;

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum CrashPoint {
    /// after the primary key's prewrite
    AfterPrimaryPrewrite,
    /// after every key is prewritten
    AfterAllPrewrites,
    /// after taking commit_ts, before committing anything
    AfterCommitTs,
    /// after the primary commit (the commit point), before any secondary
    AfterPrimaryCommit,
    /// after committing some but not all secondaries
    MidSecondaries,
}

impl CrashPoint {
    pub fn name(&self) -> &'static str {
        match self {
            CrashPoint::AfterPrimaryPrewrite => "after-primary-prewrite",
            CrashPoint::AfterAllPrewrites => "after-all-prewrites",
            CrashPoint::AfterCommitTs => "after-commit-ts",
            CrashPoint::AfterPrimaryCommit => "after-primary-commit",
            CrashPoint::MidSecondaries => "mid-secondaries",
        }
    }
}

/// Record the abandoned transaction (for later analysis), then die immediately.
pub fn crash_now(point: CrashPoint, start_ts: u64, keys: &[String]) -> ! {
    if let Ok(path) = std::env::var("PERC_CRASHLOG") {
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
            let _ = writeln!(f, "{} {} {}", point.name(), start_ts, keys.join(","));
            let _ = f.sync_all();
        }
    }
    std::process::exit(137);
}
