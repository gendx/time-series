use crate::config::{Format, Source};
use crate::parser::{self, Parser};
use crate::util::Bytes;
use anyhow::Result;
#[cfg(any(not(feature = "gzip"), not(feature = "zip")))]
use anyhow::bail;
use chrono::serde::ts_seconds;
use chrono::{DateTime, Utc};
use futures::{FutureExt, select};
use get_size2::GetSize;
use jinterner::{ArrayOrder, ExtendJinterners, IValue, Jinterners, Mapping, Stats};
use log::{debug, error, info, trace, warn};
use rand::RngExt;
use reqwest::Client;
use serde::de::{DeserializeSeed, Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::io::{ErrorKind, Write};
use std::ops::{Div, Sub};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::time::{Instant, Interval, MissedTickBehavior};

pub struct Timeseries {
    id: usize,
    rx_cancel: Receiver<()>,
    client: Client,
    source: Arc<Source>,
    interval: Interval,
    context: Option<Box<Context>>,
}

struct Context {
    id: usize,
    source: Arc<Source>,
    rotate_frequency: Option<Duration>,
    parser: Box<dyn Parser + Send>,
    database: Database,
    snapshot_mark: SnapshotMark,
    incremental: Vec<u8>,
    total_network_bytes: u64,
    prev_postcard_bytes: Option<usize>,
    prev_brotli_bytes: Option<isize>,
    prev_stats: Stats,
    prev_sizes: Sizes,
}

impl Timeseries {
    fn with_context<T, F>(&mut self, f: F) -> T
    where
        F: FnOnce(&mut Context) -> T,
    {
        f(self.context.as_mut().unwrap())
    }

    async fn with_async_context<T, F>(&mut self, f: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(&mut Context) -> T + Send + 'static,
    {
        // Move the context into the async task so that it's Send + 'static.
        let mut context: Box<Context> = self.context.take().unwrap();
        match tokio::task::spawn_blocking(move || {
            let t = f(&mut context);
            (context, t)
        })
        .await
        {
            Ok((context, t)) => {
                self.context = Some(context);
                t
            }
            Err(e) => std::panic::resume_unwind(e.into_panic()),
        }
    }

    pub fn new(
        id: usize,
        source: Arc<Source>,
        now: Instant,
        rx_cancel: Receiver<()>,
    ) -> Result<Self> {
        let frequency: Duration = (&source.frequency).try_into()?;
        let delay = Duration::from_secs(rand::rng().random_range(1..=frequency.as_secs()));
        let start = now + delay;
        let mut interval = tokio::time::interval_at(start, frequency);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        info!(
            "[{id}] Scheduled a timer from {:?} (in {delay:?}) every {:?} for {:?}",
            Utc::now() + delay,
            source.frequency,
            source.title
        );

        let array_order = if source.options.unordered_arrays {
            ArrayOrder::Unordered
        } else {
            ArrayOrder::Preserve
        };
        let parser: Box<dyn Parser + Send> = match source.format {
            Format::Json => {
                info!("[{id}] Configured a json parser, options: {array_order:?}");
                Box::new(parser::JsonParser { array_order })
            }
            Format::GzippedJson => {
                #[cfg(not(feature = "gzip"))]
                bail!(
                    "[{id}] Parser for the \"json.gz\" format isn't compiled. Please recompile with the \"gzip\" feature enabled to use it."
                );
                #[cfg(feature = "gzip")]
                {
                    info!("[{id}] Configured a json.gz parser, options: {array_order:?}");
                    Box::new(parser::GzippedJsonParser { array_order })
                }
            }
            Format::ZippedJson => {
                #[cfg(not(feature = "zip"))]
                bail!(
                    "[{id}] Parser for the \"json.zip\" format isn't compiled. Please recompile with the \"zip\" feature enabled to use it."
                );
                #[cfg(feature = "zip")]
                {
                    info!("[{id}] Configured a json.zip parser, options: {array_order:?}");
                    Box::new(parser::ZippedJsonParser { array_order })
                }
            }
        };
        let context = Some(Box::new(Context::new(id, source.clone(), parser)?));

        Ok(Self {
            id,
            rx_cancel,
            client: Client::new(),
            source,
            interval,
            context,
        })
    }

    pub async fn run(&mut self) -> Result<()> {
        if let Err(e) = tokio::fs::create_dir_all(&self.source.target.directory).await {
            error!(
                "[{}] Failed to create directory {}: {:?}",
                self.id, self.source.target.directory, e
            );
        }

        let mut file_path = PathBuf::from(&self.source.target.directory);
        file_path.push(&self.source.target.filename);

        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&file_path)
            .await?;
        self.load(&mut file, &file_path).await?;
        let mut file = BufWriter::new(file);

        if self.with_context(|context| context.should_rotate()) {
            file = self.rotate(file, &file_path).await?;
        }

        let mut prev_ivalue = None;

        for i in 1u64.. {
            // Make sure the cancellation signal gets a chance to be received
            // even if the interval is too frequent and the select call is
            // unfair.
            match self.rx_cancel.try_recv() {
                Err(TryRecvError::Empty) => (),
                res => {
                    trace!(
                        "[{}] Received a stop signal {:?}, exiting the loop",
                        self.id, res
                    );
                    break;
                }
            }

            select! {
                _ = self.interval.tick().fuse() => (),
                res = self.rx_cancel.recv().fuse() => {
                    trace!("[{}] Received a stop signal {:?}, exiting the loop", self.id, res);
                    break;
                }
            }

            let timestamp = DateTime::from_timestamp_secs(Utc::now().timestamp()).unwrap();
            let value = self.fetch(i).await;

            let same = match value {
                Value::Value(ivalue) => {
                    if let Some((prev, ref mut prev_count)) = prev_ivalue
                        && prev == ivalue
                    {
                        *prev_count += 1;
                        trace!(
                            "[{}] Received the same value for {} iterations in a row",
                            self.id, prev_count
                        );
                        true
                    } else {
                        prev_ivalue = Some((ivalue, 1));
                        false
                    }
                }
                Value::Error(_) => true,
            };

            self.with_context(|context| {
                context.database.series.push(DataPoint { timestamp, value });
            });
            self.serialize_diff(&mut file).await?;
            self.with_async_context(|context| context.check_incremental_db())
                .await;

            if !same {
                self.with_async_context(|context| {
                    context.optimize_check();
                    context.print_interner_stats();
                })
                .await;
            }

            if self.with_context(|context| context.should_rotate()) {
                file = self.rotate(file, &file_path).await?;
                prev_ivalue = None;
            }
        }

        Ok(())
    }

    async fn load(&mut self, file: &mut File, file_path: &Path) -> Result<()> {
        let mut incremental = Vec::new();
        file.read_to_end(&mut incremental).await?;

        let bytes = incremental.len();
        if bytes == 0 {
            info!(
                "[{}] Starting with a fresh database in {:?}",
                self.id, file_path
            );
            return Ok(());
        }
        info!(
            "[{}] Loaded {:?} from {:?}",
            self.id,
            Bytes(bytes),
            file_path
        );

        self.with_async_context(|context| context.load(incremental))
            .await?;
        Ok(())
    }

    async fn fetch(&mut self, i: u64) -> Value {
        debug!(
            "[{}] Fetching {:?}, iteration {}",
            self.id, self.source.title, i
        );

        let mut request = self.client.get(self.source.url.clone());
        for (key, value) in &self.source.http_headers {
            request = request.header(key, value);
        }
        let response = match request.send().await {
            Ok(x) => x,
            Err(e) => {
                warn!(
                    "[{}] Fetching {:?} ({:?}) failed: {:?}",
                    self.id, self.source.title, self.source.url, e,
                );
                return Value::Error(FetchError::Network {
                    error: format!("{e:?}"),
                });
            }
        };
        trace!("[{}] Status: {:?}", self.id, response.status());

        if !response.status().is_success() {
            warn!(
                "[{}] Fetching {:?} ({:?}) returned error status {:?}",
                self.id, self.source.title, self.source.url, response
            );
            return Value::Error(FetchError::HttpResponse {
                code: response.status().as_u16(),
                error: format!("{response:?}"),
            });
        }

        let bytes = match response.bytes().await {
            Ok(x) => x,
            Err(e) => {
                warn!(
                    "[{}] Fetching {:?} ({:?}) failed: {:?}",
                    self.id, self.source.title, self.source.url, e,
                );
                return Value::Error(FetchError::Network {
                    error: format!("{e:?}"),
                });
            }
        };

        self.with_async_context(move |context| context.parse(&bytes))
            .await
    }

    async fn serialize_diff(&mut self, file: &mut BufWriter<File>) -> Result<()> {
        let (incremental, prev_bytes) = self
            .with_async_context(|context| context.serialize_diff())
            .await?;

        if let Err(e) = file.write_all(&incremental[prev_bytes..]).await {
            error!(
                "[{}] Failed to write database diff to file: {:?}",
                self.id, e
            );
        }
        if let Err(e) = file.flush().await {
            error!(
                "[{}] Failed to flush database diff to file: {:?}",
                self.id, e
            );
        }

        self.with_context(|context| {
            context.incremental = incremental;
        });

        Ok(())
    }

    async fn rotate(&mut self, file: BufWriter<File>, file_path: &Path) -> Result<BufWriter<File>> {
        self.serialize_opt().await?;
        self.with_context(|context| context.reset());
        file.get_ref().sync_all().await?;
        drop(file);
        Ok(BufWriter::new(
            OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(file_path)
                .await?,
        ))
    }

    async fn serialize_opt(&mut self) -> Result<()> {
        let base_path = PathBuf::from(&self.source.target.directory);
        let mut i = 0u64;
        let mut file = loop {
            i += 1;
            let file_path = base_path.join(format!("{}.br.{}", self.source.target.filename, i));
            match File::create_new(&file_path).await {
                Ok(file) => {
                    debug!("[{}] Writing database to {:?}", self.id, file_path);
                    break file;
                }
                Err(e) => {
                    if let ErrorKind::AlreadyExists = e.kind() {
                        continue;
                    } else {
                        error!(
                            "[{}] Failed to create rotated file {:?}: {:?}",
                            self.id, file_path, e
                        );
                        return Err(e.into());
                    }
                }
            }
        };

        let optimized: Vec<u8> = self
            .with_async_context(|context| context.optimize())
            .await?;

        if let Err(e) = file.write_all(optimized.as_slice()).await {
            error!("[{}] Failed to write rotated database: {:?}", self.id, e);
            return Err(e.into());
        }

        Ok(())
    }
}

impl Context {
    fn new(id: usize, source: Arc<Source>, parser: Box<dyn Parser + Send>) -> Result<Self> {
        let rotate_frequency = source
            .rotate
            .frequency
            .as_ref()
            .map(TryInto::try_into)
            .transpose()?;
        Ok(Self {
            id,
            source,
            rotate_frequency,
            parser,
            database: Database::default(),
            snapshot_mark: SnapshotMark::default(),
            incremental: Vec::new(),
            total_network_bytes: 0,
            prev_postcard_bytes: None,
            prev_brotli_bytes: None,
            prev_stats: Stats {
                u64s: 0,
                i64s: 0,
                f64s: 0,
                strings: 0,
                string_bytes: 0,
                byte_slices: 0,
                byte_slice_bytes: 0,
                arrays: 0,
                array_items: 0,
                sets: 0,
                set_items: 0,
                objects: 0,
                object_key_values: 0,
            },
            prev_sizes: Sizes::default(),
        })
    }

    fn reset(&mut self) {
        debug!("[{}] Resetting database", self.id);
        self.database = Database::default();
        self.snapshot_mark = SnapshotMark::default();
        self.incremental = Vec::new();
        self.total_network_bytes = 0;
        self.prev_postcard_bytes = None;
        self.prev_brotli_bytes = None;
        self.prev_stats.u64s = 0;
        self.prev_stats.i64s = 0;
        self.prev_stats.f64s = 0;
        self.prev_stats.strings = 0;
        self.prev_stats.string_bytes = 0;
        self.prev_stats.byte_slices = 0;
        self.prev_stats.byte_slice_bytes = 0;
        self.prev_stats.arrays = 0;
        self.prev_stats.array_items = 0;
        self.prev_stats.sets = 0;
        self.prev_stats.set_items = 0;
        self.prev_stats.objects = 0;
        self.prev_stats.object_key_values = 0;
        self.prev_sizes = Sizes::default();
    }

    fn load(&mut self, incremental: Vec<u8>) -> Result<()> {
        self.incremental = incremental;
        self.database = self.load_incremental_db()?;
        info!("[{}] Loaded database", self.id);
        self.snapshot_mark = self.database.snapshot().mark();

        self.total_network_bytes = 0;
        self.prev_postcard_bytes = None;
        self.prev_brotli_bytes = None;
        self.prev_stats = self.database.jinterners.stats();
        self.prev_sizes = Sizes {
            total: self.database.jinterners.get_size(),
            u64s: self.database.jinterners.get_size_u64s(),
            i64s: self.database.jinterners.get_size_i64s(),
            f64s: self.database.jinterners.get_size_f64s(),
            strings: self.database.jinterners.get_size_strings(),
            byte_slices: self.database.jinterners.get_size_bytes_slices(),
            arrays: self.database.jinterners.get_size_arrays(),
            sets: self.database.jinterners.get_size_sets(),
            objects: self.database.jinterners.get_size_objects(),
        };
        self.prev_sizes.clamp(&self.prev_stats);

        Ok(())
    }

    fn load_incremental_db(&mut self) -> Result<Database> {
        let mut database = Database::default();
        let mut bytes = self.incremental.as_slice();
        let mut count = 0;

        while !bytes.is_empty() {
            let mut deserializer = postcard::Deserializer::from_bytes(bytes);
            match DeserializeSeed::deserialize(
                ExtendDatabase {
                    database: &mut database,
                },
                &mut deserializer,
            ) {
                Ok(()) => (),
                Err(e) => {
                    error!(
                        "[{}] Failed to deserialize chunk {}: {:?}",
                        self.id, count, e
                    );
                    return Err(e.into());
                }
            };
            bytes = match deserializer.finalize() {
                Ok(bytes) => bytes,
                Err(e) => {
                    error!(
                        "[{}] Failed to deserialize chunk {}: {:?}",
                        self.id, count, e
                    );
                    return Err(e.into());
                }
            };
            count += 1;
        }

        Ok(database)
    }

    fn parse(&mut self, bytes: &[u8]) -> Value {
        self.total_network_bytes += bytes.len() as u64;
        trace!(
            "[{}] Received {:?} | total {:?}",
            self.id,
            Bytes(bytes.len()),
            Bytes(self.total_network_bytes)
        );

        let start = Instant::now();
        let ivalue = match self.parser.parse(bytes, &mut self.database.jinterners) {
            Ok(x) => x,
            Err(e) => {
                warn!("[{}] Parsing failed: {:?}", self.id, e);
                return Value::Error(FetchError::Parse {
                    error: format!("{e:?}"),
                });
            }
        };
        let parse_time = Instant::now().duration_since(start);
        trace!(
            "[{}] Parsed and interned value in {:?} ({:?}/s)",
            self.id,
            parse_time,
            throughput(bytes.len(), parse_time)
        );

        Value::Value(ivalue)
    }

    fn serialize_diff(&mut self) -> Result<(Vec<u8>, usize)> {
        let snapshot = self.database.snapshot();
        let diff = snapshot.diff(self.snapshot_mark);
        self.snapshot_mark = snapshot.mark();

        let mut incremental = Vec::new();
        std::mem::swap(&mut incremental, &mut self.incremental);
        let prev_bytes = incremental.len();

        let start = Instant::now();
        let incremental = match postcard::to_extend(&diff, incremental) {
            Ok(incremental) => {
                let serialization_time = Instant::now().duration_since(start);
                trace!(
                    "[{}] Database diff serialized to postcard = {:?}, total = {:?} in {:?} ({:?}/s)",
                    self.id,
                    Bytes(incremental.len() - prev_bytes),
                    Bytes(incremental.len()),
                    serialization_time,
                    throughput(incremental.len() - prev_bytes, serialization_time)
                );
                incremental
            }
            Err(e) => {
                error!("[{}] Failed to serialize database diff: {:?}", self.id, e);
                return Err(e.into());
            }
        };

        Ok((incremental, prev_bytes))
    }

    fn check_incremental_db(&mut self) {
        let Ok(database) = self.load_incremental_db() else {
            return;
        };

        if database != self.database {
            error!("[{}] Self-check of database failed", self.id);
        } else {
            trace!("[{}] Self-check of database successful", self.id);
        }
    }

    fn optimize_check(&mut self) {
        let i = self.database.series.len();

        let start = Instant::now();
        let jinterners_opt = self.database.jinterners.optimize(None);
        let optimization_time = Instant::now().duration_since(start);

        let arena_size = self.database.jinterners.get_size();
        let database_opt = match jinterners_opt {
            None => {
                trace!(
                    "[{}] Arena optimized in {:?} ({:?}/s)",
                    self.id,
                    optimization_time,
                    throughput(arena_size, optimization_time)
                );
                None
            }
            Some((jinterners, ref mapping)) => {
                let start = Instant::now();
                let series = self
                    .database
                    .series
                    .iter()
                    .map(|DataPoint { timestamp, value }| DataPoint {
                        timestamp: *timestamp,
                        value: value.map(mapping),
                    })
                    .collect();
                let mapped_time = Instant::now().duration_since(start);

                trace!(
                    "[{}] Arena optimized in {:?} ({:?}/s), mapped in {:?}",
                    self.id,
                    optimization_time,
                    throughput(arena_size, optimization_time),
                    mapped_time
                );
                Some(Database { jinterners, series })
            }
        };

        let start = Instant::now();
        let serialized = match postcard::to_stdvec(database_opt.as_ref().unwrap_or(&self.database))
        {
            Err(e) => {
                warn!("[{}] Failed to serialize database: {:?}", self.id, e);
                return;
            }
            Ok(serialized) => serialized,
        };

        let serialization_time = Instant::now().duration_since(start);
        let bytes = serialized.len();
        match self.prev_postcard_bytes {
            None => trace!(
                "[{}] Database serialized to postcard = {:?} / average = {:?} in {:?} ({:?}/s)",
                self.id,
                Bytes(bytes),
                Bytes(bytes / i),
                serialization_time,
                throughput(bytes, serialization_time)
            ),
            Some(prev_postcard_bytes) => trace!(
                "[{}] Database serialized to postcard = {:?} / average = {:?} / delta = {:?} in {:?} ({:?}/s)",
                self.id,
                Bytes(bytes),
                Bytes(bytes / i),
                Bytes(bytes - prev_postcard_bytes),
                serialization_time,
                throughput(bytes, serialization_time)
            ),
        }
        self.prev_postcard_bytes = Some(bytes);

        let start = Instant::now();
        let mut compressed = Vec::new();
        let mut writer = brotli::CompressorWriter::new(&mut compressed, 4096, 6, 22);

        if let Err(e) = writer.write_all(&serialized) {
            warn!("[{}] Failed to compress data: {:?}", self.id, e);
            return;
        }
        if let Err(e) = writer.flush() {
            warn!("[{}] Failed to compress data: {:?}", self.id, e);
            return;
        }
        drop(writer);

        let compression_time = Instant::now().duration_since(start);
        let compressed_bytes = compressed.len();
        match self.prev_brotli_bytes {
            None => trace!(
                "[{}] Data compressed to brotli = {:?} ({:.1}%) / average = {:?} in {:?} ({:?}/s | {:?}/s)",
                self.id,
                Bytes(compressed_bytes),
                compressed_bytes as f64 * 100.0 / bytes as f64,
                Bytes(compressed_bytes / i),
                compression_time,
                throughput(bytes, compression_time),
                throughput(compressed_bytes, compression_time)
            ),
            Some(prev_brotli_bytes) => trace!(
                "[{}] Data compressed to brotli = {:?} ({:.1}%) / average = {:?} / delta = {:?} in {:?} ({:?}/s | {:?}/s)",
                self.id,
                Bytes(compressed_bytes),
                compressed_bytes as f64 * 100.0 / bytes as f64,
                Bytes(compressed_bytes / i),
                Bytes(compressed_bytes as isize - prev_brotli_bytes),
                compression_time,
                throughput(bytes, compression_time),
                throughput(compressed_bytes, compression_time)
            ),
        };
        self.prev_brotli_bytes = Some(compressed_bytes as isize);
    }

    fn should_rotate(&self) -> bool {
        if let Some(memory_limit) = self.source.rotate.memory_limit {
            let database_size = self.database.get_size();
            if database_size as u64 >= memory_limit {
                info!(
                    "[{}] In-memory database size of {:?} reached limit of {:?}, rotating",
                    self.id,
                    Bytes(database_size),
                    Bytes(memory_limit)
                );
                return true;
            }
        }

        if let Some(duration) = self.rotate_frequency
            && let Some(first) = self.database.series.first()
        {
            let limit = first.timestamp + duration;
            let now = Utc::now();
            if now >= limit {
                info!(
                    "[{}] Database created at {:?} reached rotation frequency of {:?}, rotating",
                    self.id, first.timestamp, duration
                );
                return true;
            }
        }

        false
    }

    fn optimize(&mut self) -> Result<Vec<u8>> {
        let start = Instant::now();
        let jinterners_opt = self.database.jinterners.optimize(None);
        let optimization_time = Instant::now().duration_since(start);

        let arena_size = self.database.jinterners.get_size();
        let database_opt = match jinterners_opt {
            None => {
                trace!(
                    "[{}] Arena optimized in {:?} ({:?}/s)",
                    self.id,
                    optimization_time,
                    throughput(arena_size, optimization_time)
                );
                None
            }
            Some((jinterners, ref mapping)) => {
                let start = Instant::now();
                let series = self
                    .database
                    .series
                    .iter()
                    .map(|DataPoint { timestamp, value }| DataPoint {
                        timestamp: *timestamp,
                        value: value.map(mapping),
                    })
                    .collect();
                let mapped_time = Instant::now().duration_since(start);

                trace!(
                    "[{}] Arena optimized in {:?}, mapped in {:?}",
                    self.id, optimization_time, mapped_time
                );
                Some(Database { jinterners, series })
            }
        };

        let start = Instant::now();
        let serialized = match postcard::to_stdvec(database_opt.as_ref().unwrap_or(&self.database))
        {
            Err(e) => {
                error!("[{}] Failed to serialize database: {:?}", self.id, e);
                return Err(e.into());
            }
            Ok(serialized) => serialized,
        };

        let serialization_time = Instant::now().duration_since(start);
        let bytes = serialized.len();
        debug!(
            "[{}] Database serialized to postcard = {:?} in {:?} ({:?}/s)",
            self.id,
            Bytes(bytes),
            serialization_time,
            throughput(bytes, serialization_time)
        );
        self.prev_postcard_bytes = Some(bytes);

        let start = Instant::now();
        let mut compressed = Vec::new();
        let mut writer = brotli::CompressorWriter::new(&mut compressed, 4096, 6, 22);

        if let Err(e) = writer.write_all(&serialized) {
            error!("[{}] Failed to compress data: {:?}", self.id, e);
            return Err(e.into());
        }
        if let Err(e) = writer.flush() {
            error!("[{}] Failed to compress data: {:?}", self.id, e);
            return Err(e.into());
        }
        drop(writer);

        let compression_time = Instant::now().duration_since(start);
        let compressed_bytes = compressed.len();
        debug!(
            "[{}] Data compressed to brotli = {:?} ({:.1}%) in {:?} ({:?}/s | {:?}/s)",
            self.id,
            Bytes(compressed_bytes),
            compressed_bytes as f64 * 100.0 / bytes as f64,
            compression_time,
            throughput(bytes, compression_time),
            throughput(compressed_bytes, compression_time)
        );

        Ok(compressed)
    }

    fn print_interner_stats(&mut self) {
        let i = self.database.series.len();
        let stats = self.database.jinterners.stats();
        let mut sizes = Sizes {
            total: self.database.jinterners.get_size(),
            u64s: self.database.jinterners.get_size_u64s(),
            i64s: self.database.jinterners.get_size_i64s(),
            f64s: self.database.jinterners.get_size_f64s(),
            strings: self.database.jinterners.get_size_strings(),
            byte_slices: self.database.jinterners.get_size_bytes_slices(),
            arrays: self.database.jinterners.get_size_arrays(),
            sets: self.database.jinterners.get_size_sets(),
            objects: self.database.jinterners.get_size_objects(),
        };
        sizes.clamp(&stats);

        self.trace_stats("Current interners stats", &stats);
        self.trace_stats(
            "Current interners stats/iter",
            &Stats {
                u64s: stats.u64s / i,
                i64s: stats.i64s / i,
                f64s: stats.f64s / i,
                strings: stats.strings / i,
                string_bytes: stats.string_bytes / i,
                byte_slices: stats.byte_slices / i,
                byte_slice_bytes: stats.byte_slice_bytes / i,
                arrays: stats.arrays / i,
                array_items: stats.array_items / i,
                sets: stats.sets / i,
                set_items: stats.set_items / i,
                objects: stats.objects / i,
                object_key_values: stats.object_key_values / i,
            },
        );
        self.trace_stats(
            "Current interners stats delta",
            &Stats {
                u64s: stats.u64s - self.prev_stats.u64s,
                i64s: stats.i64s - self.prev_stats.i64s,
                f64s: stats.f64s - self.prev_stats.f64s,
                strings: stats.strings - self.prev_stats.strings,
                string_bytes: stats.string_bytes - self.prev_stats.string_bytes,
                byte_slices: stats.byte_slices - self.prev_stats.byte_slices,
                byte_slice_bytes: stats.byte_slice_bytes - self.prev_stats.byte_slice_bytes,
                arrays: stats.arrays - self.prev_stats.arrays,
                array_items: stats.array_items - self.prev_stats.array_items,
                sets: stats.sets - self.prev_stats.sets,
                set_items: stats.set_items - self.prev_stats.set_items,
                objects: stats.objects - self.prev_stats.objects,
                object_key_values: stats.object_key_values - self.prev_stats.object_key_values,
            },
        );

        self.trace_bytes("Current interners usage", &sizes);
        self.trace_bytes("Current interners usage/iter", &(sizes / i));
        self.trace_bytes("Current interners usage delta", &(sizes - self.prev_sizes));

        self.prev_stats = stats;
        self.prev_sizes = sizes;
    }

    fn trace_stats(&self, title: &str, stats: &Stats) {
        let mut nonzero = false;

        let mut msg = format!("[{}] {}:", self.id, title);
        if stats.u64s != 0 {
            msg += &format!(" {} u64s", stats.u64s);
            nonzero = true;
        }
        if stats.i64s != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" {} i64s", stats.i64s);
            nonzero = true;
        }
        if stats.f64s != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" {} f64s", stats.f64s);
            nonzero = true;
        }
        if stats.strings != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" {} strings of {} bytes", stats.strings, stats.string_bytes);
            nonzero = true;
        }
        if stats.byte_slices != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(
                " {} byte slices of {} bytes",
                stats.byte_slices, stats.byte_slice_bytes
            );
            nonzero = true;
        }
        if stats.arrays != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" {} arrays of {} items", stats.arrays, stats.array_items);
            nonzero = true;
        }
        if stats.sets != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" {} sets of {} items", stats.sets, stats.set_items);
            nonzero = true;
        }
        if stats.objects != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(
                " {} objects of {} key-values",
                stats.objects, stats.object_key_values
            );
            nonzero = true;
        }
        if !nonzero {
            msg += " empty";
        }

        trace!("{msg}");
    }

    fn trace_bytes(&self, title: &str, sizes: &Sizes) {
        let mut nonzero = false;

        let mut msg = format!("[{}] {}:", self.id, title);
        if sizes.total != 0 {
            msg += &format!(" total = {:?}", Bytes(sizes.total));
            nonzero = true;
        }
        if sizes.u64s != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" u64s = {:?}", Bytes(sizes.u64s));
            nonzero = true;
        }
        if sizes.i64s != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" i64s = {:?}", Bytes(sizes.i64s));
            nonzero = true;
        }
        if sizes.f64s != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" f64s = {:?}", Bytes(sizes.f64s));
            nonzero = true;
        }
        if sizes.strings != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" strings = {:?}", Bytes(sizes.strings));
            nonzero = true;
        }
        if sizes.byte_slices != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" byte slices = {:?}", Bytes(sizes.byte_slices));
            nonzero = true;
        }
        if sizes.arrays != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" arrays = {:?}", Bytes(sizes.arrays));
            nonzero = true;
        }
        if sizes.sets != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" sets = {:?}", Bytes(sizes.sets));
            nonzero = true;
        }
        if sizes.objects != 0 {
            if nonzero {
                msg.push(',');
            }
            msg += &format!(" objects = {:?}", Bytes(sizes.objects));
            nonzero = true;
        }
        if !nonzero {
            msg += &format!(" {:?}", Bytes(0usize));
        }

        trace!("{msg}");
    }
}

fn throughput(bytes: usize, duration: Duration) -> Bytes<u64> {
    Bytes((bytes as f64 / duration.as_secs_f64()) as u64)
}

#[derive(Default, Clone, Copy)]
struct Sizes {
    total: usize,
    u64s: usize,
    i64s: usize,
    f64s: usize,
    strings: usize,
    byte_slices: usize,
    arrays: usize,
    sets: usize,
    objects: usize,
}

impl Sizes {
    fn clamp(&mut self, stats: &Stats) {
        if stats.u64s == 0 {
            self.u64s = 0;
        }
        if stats.i64s == 0 {
            self.i64s = 0;
        }
        if stats.f64s == 0 {
            self.f64s = 0;
        }
        if stats.strings == 0 {
            self.strings = 0;
        }
        if stats.byte_slices == 0 {
            self.byte_slices = 0;
        }
        if stats.arrays == 0 {
            self.arrays = 0;
        }
        if stats.sets == 0 {
            self.sets = 0;
        }
        if stats.objects == 0 {
            self.objects = 0;
        }
    }
}

impl Sub for Sizes {
    type Output = Self;

    fn sub(self, other: Self) -> Self {
        Self {
            total: self.total - other.total,
            u64s: self.u64s - other.u64s,
            i64s: self.i64s - other.i64s,
            f64s: self.f64s - other.f64s,
            strings: self.strings - other.strings,
            byte_slices: self.byte_slices - other.byte_slices,
            arrays: self.arrays - other.arrays,
            sets: self.sets - other.sets,
            objects: self.objects - other.objects,
        }
    }
}

impl Div<usize> for Sizes {
    type Output = Self;

    fn div(self, other: usize) -> Self {
        Self {
            total: self.total / other,
            u64s: self.u64s / other,
            i64s: self.i64s / other,
            f64s: self.f64s / other,
            strings: self.strings / other,
            byte_slices: self.byte_slices / other,
            arrays: self.arrays / other,
            sets: self.sets / other,
            objects: self.objects / other,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, GetSize)]
struct DataPoint {
    #[serde(with = "ts_seconds")]
    timestamp: DateTime<Utc>,
    value: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, GetSize)]
enum Value {
    Value(IValue),
    Error(FetchError),
}

impl Value {
    fn map(&self, mapping: &Mapping) -> Self {
        match self {
            Value::Value(v) => Value::Value(mapping.map(*v)),
            Value::Error(e) => Value::Error(e.clone()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, GetSize)]
enum FetchError {
    Network { error: String },
    HttpResponse { code: u16, error: String },
    Parse { error: String },
}

#[derive(Default, PartialEq, Eq, Serialize, Deserialize, GetSize)]
struct Database {
    jinterners: Jinterners,
    series: Vec<DataPoint>,
}

impl Database {
    fn snapshot(&self) -> Snapshot<'_> {
        Snapshot {
            jinterners: self.jinterners.snapshot(),
            series: &self.series,
        }
    }
}

#[derive(Default, Clone, Copy)]
struct SnapshotMark {
    jinterners: jinterner::SnapshotMark,
    series_mark: usize,
}

struct Snapshot<'a> {
    jinterners: jinterner::Snapshot<'a>,
    series: &'a [DataPoint],
}

impl Snapshot<'_> {
    fn mark(&self) -> SnapshotMark {
        SnapshotMark {
            jinterners: self.jinterners.mark(),
            series_mark: self.series.len(),
        }
    }

    fn diff(&self, start: SnapshotMark) -> SnapshotDiff<'_> {
        SnapshotDiff {
            jinterners: self.jinterners.diff(start.jinterners),
            series: &self.series[start.series_mark..],
        }
    }
}

struct SnapshotDiff<'a> {
    jinterners: jinterner::SnapshotDiff<'a>,
    series: &'a [DataPoint],
}

impl Serialize for SnapshotDiff<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        (&self.jinterners, &self.series).serialize(serializer)
    }
}

struct ExtendDatabase<'a> {
    database: &'a mut Database,
}

impl<'de> DeserializeSeed<'de> for ExtendDatabase<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_tuple(
            2,
            ExtendDatabaseVisitor {
                database: self.database,
            },
        )
    }
}

struct ExtendDatabaseVisitor<'a> {
    database: &'a mut Database,
}

impl<'de> Visitor<'de> for ExtendDatabaseVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("a tuple with 2 elements")
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        seq.next_element_seed(ExtendJinterners::new(&mut self.database.jinterners))?
            .ok_or_else(|| A::Error::invalid_length(0, &self))?;
        seq.next_element_seed(ExtendSeries {
            series: &mut self.database.series,
        })?
        .ok_or_else(|| A::Error::invalid_length(1, &self))?;
        Ok(())
    }
}

struct ExtendSeries<'a> {
    series: &'a mut Vec<DataPoint>,
}

impl<'de> DeserializeSeed<'de> for ExtendSeries<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_seq(ExtendSeriesVisitor {
            series: self.series,
        })
    }
}

struct ExtendSeriesVisitor<'a> {
    series: &'a mut Vec<DataPoint>,
}

impl<'de> Visitor<'de> for ExtendSeriesVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(formatter, "a sequence of data points")
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<(), A::Error>
    where
        A: SeqAccess<'de>,
    {
        if let Some(additional) = seq.size_hint() {
            self.series.reserve(additional);
        }

        while let Some(item) = seq.next_element()? {
            self.series.push(item);
        }
        Ok(())
    }
}
