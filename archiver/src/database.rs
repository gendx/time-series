use chrono::serde::ts_seconds;
use chrono::{DateTime, Utc};
use get_size2::GetSize;
use jinterner::{ExtendJinterners, IValue, Jinterners, Mapping};
use serde::de::{DeserializeSeed, Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Default, PartialEq, Eq, Serialize, Deserialize, GetSize)]
pub struct Database {
    pub jinterners: Jinterners,
    pub series: Vec<DataPoint>,
}

impl Database {
    pub fn snapshot(&self) -> Snapshot<'_> {
        Snapshot {
            jinterners: self.jinterners.snapshot(),
            series: &self.series,
        }
    }

    pub fn deserialize_bytes(mut bytes: &[u8]) -> Result<Self, postcard::Error> {
        let mut database = Database::default();

        while !bytes.is_empty() {
            let mut deserializer = postcard::Deserializer::from_bytes(bytes);
            DeserializeSeed::deserialize(
                ExtendDatabase {
                    database: &mut database,
                },
                &mut deserializer,
            )?;
            bytes = deserializer.finalize()?;
        }

        Ok(database)
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, GetSize)]
pub struct DataPoint {
    #[serde(with = "ts_seconds")]
    pub timestamp: DateTime<Utc>,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, GetSize)]
pub enum Value {
    Value(IValue),
    Error(FetchError),
}

impl Value {
    pub fn map(&self, mapping: &Mapping) -> Self {
        match self {
            Value::Value(v) => Value::Value(mapping.map(*v)),
            Value::Error(e) => Value::Error(e.clone()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, GetSize)]
pub enum FetchError {
    Network { error: String },
    HttpResponse { code: u16, error: String },
    Parse { error: String },
}

pub struct Snapshot<'a> {
    jinterners: jinterner::Snapshot<'a>,
    series: &'a [DataPoint],
}

impl Snapshot<'_> {
    pub fn mark(&self) -> SnapshotMark {
        SnapshotMark {
            jinterners: self.jinterners.mark(),
            series_mark: self.series.len(),
        }
    }

    pub fn diff(&self, start: SnapshotMark) -> SnapshotDiff<'_> {
        SnapshotDiff {
            jinterners: self.jinterners.diff(start.jinterners),
            series: &self.series[start.series_mark..],
        }
    }
}

#[derive(Default, Clone, Copy)]
pub struct SnapshotMark {
    jinterners: jinterner::SnapshotMark,
    series_mark: usize,
}

pub struct SnapshotDiff<'a> {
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
