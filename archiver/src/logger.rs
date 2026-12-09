use anyhow::Result;
use chrono::{SecondsFormat, Utc};
use log::{Level, LevelFilter, Log, Metadata, Record};
use std::fmt::Arguments;
use std::fs::OpenOptions;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

pub struct Logger {
    path_error: PathBuf,
    path_warn: PathBuf,
    path_info: PathBuf,
    path_debug: PathBuf,
    path_trace: PathBuf,
}

impl Logger {
    pub fn new(directory: &str) -> Self {
        println!("Logging to {directory}");
        Self {
            path_error: Path::new(directory).join("error.log"),
            path_warn: Path::new(directory).join("warn.log"),
            path_info: Path::new(directory).join("info.log"),
            path_debug: Path::new(directory).join("debug.log"),
            path_trace: Path::new(directory).join("trace.log"),
        }
    }

    pub fn init(self) -> Result<()> {
        log::set_boxed_logger(Box::new(self))?;
        log::set_max_level(LevelFilter::Trace);
        println!("Installed logger");
        Ok(())
    }

    fn level_str(level: Level) -> &'static str {
        match level {
            Level::Error => "ERROR",
            Level::Warn => "WARN ",
            Level::Info => "INFO ",
            Level::Debug => "DEBUG",
            Level::Trace => "TRACE",
        }
    }

    fn append(path: &Path, now: &str, metadata: &Metadata, args: &Arguments) -> io::Result<()> {
        let file = OpenOptions::new().append(true).create(true).open(path)?;
        let mut file = BufWriter::new(file);
        write!(
            file,
            "[{now} {level} {target}] ",
            level = Self::level_str(metadata.level()),
            target = metadata.target()
        )?;
        file.write_fmt(*args)?;
        file.write_all(b"\n")?;
        file.flush()?;
        Ok(())
    }
}

impl Log for Logger {
    fn enabled(&self, _metadata: &Metadata) -> bool {
        true
    }

    fn log(&self, record: &Record) {
        if !self.enabled(record.metadata()) {
            return;
        }

        let now_str = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);

        if record.level() <= Level::Error
            && let Err(e) =
                Self::append(&self.path_error, &now_str, record.metadata(), record.args())
        {
            eprintln!("Failed to log: {e:?}");
        }
        if record.level() <= Level::Warn
            && let Err(e) =
                Self::append(&self.path_warn, &now_str, record.metadata(), record.args())
        {
            eprintln!("Failed to log: {e:?}");
        }
        if record.level() <= Level::Info
            && let Err(e) =
                Self::append(&self.path_info, &now_str, record.metadata(), record.args())
        {
            eprintln!("Failed to log: {e:?}");
        }
        if record.level() <= Level::Debug
            && let Err(e) =
                Self::append(&self.path_debug, &now_str, record.metadata(), record.args())
        {
            eprintln!("Failed to log: {e:?}");
        }
        if record.level() <= Level::Trace
            && let Err(e) =
                Self::append(&self.path_trace, &now_str, record.metadata(), record.args())
        {
            eprintln!("Failed to log: {e:?}");
        }
    }

    fn flush(&self) {}
}
