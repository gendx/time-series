use super::Parser;
use anyhow::Result;
use jinterner::{ArrayOrder, BufferPool, IValue, InterningDeserializerMut, Jinterners};
use std::io::{Cursor, Read};
use zip::ZipArchive;

pub struct ZippedJsonParser {
    pub array_order: ArrayOrder,
}

impl Parser for ZippedJsonParser {
    fn parse(&self, bytes: &[u8], jinterners: &mut Jinterners) -> Result<IValue> {
        let mut archive = ZipArchive::new(Cursor::new(bytes))?;
        let mut map = Vec::with_capacity(archive.len());
        let mut buffers = BufferPool::default();

        for i in 0..archive.len() {
            let mut file = archive.by_index(i)?;
            let mut file_bytes = Vec::new();
            file.read_to_end(&mut file_bytes)?;

            let mut json_de = serde_json::Deserializer::from_slice(file_bytes.as_slice());
            let de = InterningDeserializerMut::new(
                &mut json_de,
                jinterners,
                &mut buffers,
                self.array_order,
            );
            let ivalue = de.deserialize()?;
            json_de.end()?;

            map.push((file.name()?.to_string(), ivalue));
        }

        let files = IValue::object_mut(jinterners, map.iter().map(|(k, v)| (k.as_str(), *v)));
        Ok(files)
    }
}
