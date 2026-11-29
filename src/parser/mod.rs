#[cfg(feature = "gzip")]
mod gzip;
#[cfg(feature = "zip")]
mod zip;

use anyhow::Result;
#[cfg(feature = "gzip")]
pub use gzip::GzippedJsonParser;
use jinterner::{ArrayOrder, IValue, Jinterners};
#[cfg(feature = "zip")]
pub use zip::ZippedJsonParser;

pub trait Parser {
    fn parse(&self, bytes: &[u8], jinterners: &mut Jinterners) -> Result<IValue>;
}

pub struct JsonParser {
    pub array_order: ArrayOrder,
}

impl Parser for JsonParser {
    fn parse(&self, bytes: &[u8], jinterners: &mut Jinterners) -> Result<IValue> {
        let ivalue = IValue::from_json_slice_mut(bytes, jinterners, self.array_order)?;
        Ok(ivalue)
    }
}
