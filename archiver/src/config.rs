use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::convert::TryFrom;
use std::fs::File;
use std::io::BufReader;
use std::sync::Arc;

pub static CONFIG_FILE: &str = "/opt/time-series/config.json";
pub static LOG_DIR: &str = "/var/log/time-series/";

pub fn get_config(path: &str) -> Result<Config> {
    let file = File::open(path).with_context(|| format!("Failed to open config file {}", path))?;
    let reader = BufReader::new(file);
    let config = serde_json::from_reader(reader)
        .with_context(|| format!("Failed to parse config file {}", path))?;
    Ok(config)
}

#[derive(Deserialize)]
pub struct Config {
    pub sources: Vec<Arc<Source>>,
}

#[derive(Deserialize)]
pub struct Source {
    pub title: String,
    pub url: String,
    pub format: Format,
    pub frequency: Duration,
    #[expect(dead_code)]
    pub reference: String,
    #[expect(dead_code)]
    pub license: String,
    pub http_headers: Vec<(String, String)>,
    pub target: Target,
    pub rotate: Rotate,
    #[serde(default)]
    pub options: Options,
}

#[derive(Deserialize)]
pub enum Format {
    #[serde(rename = "json")]
    Json,
    #[serde(rename = "json.gz")]
    GzippedJson,
    #[serde(rename = "json.zip")]
    ZippedJson,
}

#[derive(Deserialize)]
pub struct Target {
    pub directory: String,
    pub filename: String,
}

/// Rotate when any specified condition is reached.
#[derive(Deserialize)]
pub struct Rotate {
    /// Rotate when the in-memory database exceeds these many bytes.
    pub memory_limit: Option<Memory>,
    /// Rotate at the given frequency.
    pub frequency: Option<Duration>,
}

#[derive(Default, Deserialize)]
pub struct Options {
    #[serde(default)]
    pub unordered_arrays: bool,
}

#[derive(Debug, Deserialize)]
pub struct Duration {
    #[serde(default)]
    seconds: u64,
    /// 60 seconds.
    #[serde(default)]
    minutes: u64,
    /// 60 minutes.
    #[serde(default)]
    hours: u64,
    /// 24 hours.
    #[serde(default)]
    days: u64,
    /// 7 days.
    #[serde(default)]
    weeks: u64,
}

impl Duration {
    fn seconds(&self) -> Option<u64> {
        let days = self.weeks.checked_mul(7)?.checked_add(self.days)?;
        let hours = days.checked_mul(24)?.checked_add(self.hours)?;
        let minutes = hours.checked_mul(60)?.checked_add(self.minutes)?;
        let seconds = minutes.checked_mul(60)?.checked_add(self.seconds)?;
        Some(seconds)
    }
}

impl TryFrom<&Duration> for std::time::Duration {
    type Error = anyhow::Error;

    fn try_from(other: &Duration) -> Result<std::time::Duration, Self::Error> {
        let Some(seconds) = other.seconds() else {
            bail!("Duration exceeds {} seconds", u64::MAX);
        };
        if seconds == 0 {
            bail!("Duration is 0 seconds");
        }
        Ok(std::time::Duration::from_secs(seconds))
    }
}

#[derive(Debug, Deserialize)]
pub struct Memory {
    #[serde(default)]
    bytes: u64,
    /// 1024 bytes.
    #[serde(default)]
    kib: u64,
    /// 1024 KiB.
    #[serde(default)]
    mib: u64,
    /// 1024 MiB.
    #[serde(default)]
    gib: u64,
    /// 1024 GiB.
    #[serde(default)]
    tib: u64,
    /// 1024 TiB.
    #[serde(default)]
    pib: u64,
    /// 1024 PiB.
    #[serde(default)]
    eib: u64,
}

impl Memory {
    pub fn bytes(&self) -> Option<u64> {
        let pib = self.eib.checked_mul(1024)?.checked_add(self.pib)?;
        let tib = pib.checked_mul(1024)?.checked_add(self.tib)?;
        let gib = tib.checked_mul(1024)?.checked_add(self.gib)?;
        let mib = gib.checked_mul(1024)?.checked_add(self.mib)?;
        let kib = mib.checked_mul(1024)?.checked_add(self.kib)?;
        let bytes = kib.checked_mul(1024)?.checked_add(self.bytes)?;
        Some(bytes)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_duration_to_seconds() {
        assert_eq!(
            Duration {
                seconds: 0,
                minutes: 0,
                hours: 0,
                days: 0,
                weeks: 0,
            }
            .seconds(),
            Some(0)
        );
        assert_eq!(
            Duration {
                seconds: 1,
                minutes: 0,
                hours: 0,
                days: 0,
                weeks: 0,
            }
            .seconds(),
            Some(1)
        );
        assert_eq!(
            Duration {
                seconds: 0,
                minutes: 1,
                hours: 0,
                days: 0,
                weeks: 0,
            }
            .seconds(),
            Some(60)
        );
        assert_eq!(
            Duration {
                seconds: 0,
                minutes: 0,
                hours: 1,
                days: 0,
                weeks: 0,
            }
            .seconds(),
            Some(3600)
        );
        assert_eq!(
            Duration {
                seconds: 0,
                minutes: 0,
                hours: 0,
                days: 1,
                weeks: 0,
            }
            .seconds(),
            Some(86400)
        );
        assert_eq!(
            Duration {
                seconds: 0,
                minutes: 0,
                hours: 0,
                days: 0,
                weeks: 1,
            }
            .seconds(),
            Some(604800)
        );
        assert_eq!(
            Duration {
                seconds: 1,
                minutes: 1,
                hours: 1,
                days: 1,
                weeks: 1,
            }
            .seconds(),
            Some(604800 + 86400 + 3600 + 60 + 1)
        );
        assert_eq!(
            Duration {
                seconds: 2,
                minutes: 2,
                hours: 2,
                days: 2,
                weeks: 2,
            }
            .seconds(),
            Some(2 * (604800 + 86400 + 3600 + 60 + 1))
        );
    }

    #[test]
    fn test_memory_to_bytes() {
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 0,
                mib: 0,
                gib: 0,
                tib: 0,
                pib: 0,
                eib: 0,
            }
            .bytes(),
            Some(0)
        );
        assert_eq!(
            Memory {
                bytes: 1,
                kib: 0,
                mib: 0,
                gib: 0,
                tib: 0,
                pib: 0,
                eib: 0,
            }
            .bytes(),
            Some(1)
        );
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 1,
                mib: 0,
                gib: 0,
                tib: 0,
                pib: 0,
                eib: 0,
            }
            .bytes(),
            Some(0x400)
        );
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 0,
                mib: 1,
                gib: 0,
                tib: 0,
                pib: 0,
                eib: 0,
            }
            .bytes(),
            Some(0x10_0000)
        );
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 0,
                mib: 0,
                gib: 1,
                tib: 0,
                pib: 0,
                eib: 0,
            }
            .bytes(),
            Some(0x4000_0000)
        );
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 0,
                mib: 0,
                gib: 1,
                tib: 0,
                pib: 0,
                eib: 0,
            }
            .bytes(),
            Some(0x4000_0000)
        );
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 0,
                mib: 0,
                gib: 0,
                tib: 1,
                pib: 0,
                eib: 0,
            }
            .bytes(),
            Some(0x100_0000_0000)
        );
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 0,
                mib: 0,
                gib: 0,
                tib: 0,
                pib: 1,
                eib: 0,
            }
            .bytes(),
            Some(0x4_0000_0000_0000)
        );
        assert_eq!(
            Memory {
                bytes: 0,
                kib: 0,
                mib: 0,
                gib: 0,
                tib: 0,
                pib: 0,
                eib: 1,
            }
            .bytes(),
            Some(0x1000_0000_0000_0000)
        );
        assert_eq!(
            Memory {
                bytes: 1,
                kib: 1,
                mib: 1,
                gib: 1,
                tib: 1,
                pib: 1,
                eib: 1,
            }
            .bytes(),
            Some(0x1004_0100_4010_0401)
        );
    }
}
