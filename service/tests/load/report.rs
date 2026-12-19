//! Results as JSON and as a page that refreshes itself while the test runs.

use std::{fs, path::PathBuf, process::Command};

use chrono::{DateTime, Utc};
use serde::Serialize;

const PAGE: &str = include_str!("report.html");

pub fn directory() -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/load-test");
    fs::create_dir_all(&path).unwrap();
    path
}

#[derive(Serialize)]
pub struct Sample {
    /// Seconds since measuring began.
    pub at: f64,
    pub p50: u64,
    pub p95: u64,
    pub max: u64,
    pub memory_mb: f64,
    pub cpu_percent: f64,
    pub trades_per_second: f64,
    pub viewers: u64,
}

#[derive(Serialize)]
pub struct Check {
    name: &'static str,
    target: &'static str,
    result: String,
    passed: bool,
}

impl Check {
    pub fn new(name: &'static str, target: &'static str, result: String, passed: bool) -> Self {
        Self {
            name,
            target,
            result,
            passed,
        }
    }
}

#[derive(Serialize)]
pub struct Report {
    state: &'static str,
    started_at: DateTime<Utc>,
    minutes: f64,
    trades_per_second: f64,
    observed_peak: f64,
    machine: String,
    samples: Vec<Sample>,
    pub checks: Vec<Check>,
    pub facts: Vec<(String, String)>,
}

impl Report {
    pub fn new(minutes: f64, trades_per_second: f64, observed_peak: f64) -> Self {
        let report = Self {
            state: "running",
            started_at: Utc::now(),
            minutes,
            trades_per_second,
            observed_peak,
            machine: machine(),
            samples: Vec::new(),
            checks: Vec::new(),
            facts: Vec::new(),
        };
        report.write();
        report
    }

    pub fn page(&self) -> PathBuf {
        directory().join("report.html")
    }

    pub fn add(&mut self, sample: Sample) {
        if self.samples.len() % 12 == 11 {
            println!(
                "{:>5.1} min: 95% within {} ms, {:.0} MB, {:.0}% of a core, {} viewers",
                sample.at / 60.0,
                sample.p95,
                sample.memory_mb,
                sample.cpu_percent,
                sample.viewers
            );
        }
        self.samples.push(sample);
        self.write();
    }

    pub fn peak_memory(&self) -> f64 {
        self.samples.iter().map(|s| s.memory_mb).fold(0.0, f64::max)
    }

    pub fn finish(&mut self) -> bool {
        let passed = self.checks.iter().all(|c| c.passed);
        self.state = if passed { "passed" } else { "failed" };
        for check in &self.checks {
            let mark = if check.passed { "ok  " } else { "FAIL" };
            println!(
                "{mark} {}: {} (target: {})",
                check.name, check.result, check.target
            );
        }
        for (name, value) in &self.facts {
            println!("     {name}: {value}");
        }
        self.write();
        passed
    }

    fn write(&self) {
        let json = serde_json::to_string(self).unwrap();
        // Written whole and then renamed, so a refresh never loads half a page.
        for (name, text) in [
            ("report.json", json.clone()),
            ("report.html", PAGE.replace("__RESULTS__", &json)),
        ] {
            let temporary = directory().join(format!("{name}.new"));
            fs::write(&temporary, text).unwrap();
            fs::rename(temporary, directory().join(name)).unwrap();
        }
    }
}

fn machine() -> String {
    let cores = std::thread::available_parallelism().map_or(0, usize::from);
    let model = Command::new("sysctl")
        .args(["-n", "machdep.cpu.brand_string"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_else(|| std::env::consts::ARCH.to_owned());
    format!("{model}, {cores} cores, {}", std::env::consts::OS)
}
