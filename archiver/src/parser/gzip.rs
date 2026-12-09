use super::Parser;
use anyhow::Result;
use flate2::bufread::MultiGzDecoder;
use jinterner::{ArrayOrder, IValue, Jinterners};
use std::io::BufReader;

pub struct GzippedJsonParser {
    pub array_order: ArrayOrder,
}

impl Parser for GzippedJsonParser {
    fn parse(&self, bytes: &[u8], jinterners: &mut Jinterners) -> Result<IValue> {
        let gzip = BufReader::new(MultiGzDecoder::new(bytes));
        let ivalue = IValue::from_json_reader_mut(gzip, jinterners, self.array_order)?;
        Ok(ivalue)
    }
}
