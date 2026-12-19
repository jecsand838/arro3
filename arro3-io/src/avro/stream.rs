use std::io::Read;

use arrow_array::RecordBatch;
use arrow_avro::errors::AvroError;
use arrow_avro::reader::{Decoder, DecoderMode};
use arrow_avro::schema::{
    Fingerprint, FingerprintAlgorithm, SchemaStore, CONFLUENT_MAGIC, SINGLE_OBJECT_MAGIC,
};
use arrow_schema::ArrowError;
use bytes::{Buf, BytesMut};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3_arrow::error::PyArrowResult;
use pyo3_arrow::export::{Arro3RecordBatch, Arro3RecordBatchReader, Arro3Schema};
use pyo3_bytes::PyBytes;

use super::schema::{wire_key, PySchemaStore};
use super::{export_reader, ReadOptions};
use crate::utils::FileReader;

impl PySchemaStore {
    fn prefix(&self) -> (&'static [u8], usize) {
        match self.algorithm {
            FingerprintAlgorithm::Rabin => (&SINGLE_OBJECT_MAGIC, 10),
            FingerprintAlgorithm::Id => (&CONFLUENT_MAGIC, 5),
            FingerprintAlgorithm::Id64 => (&CONFLUENT_MAGIC, 9),
        }
    }

    fn frame_key(&self, data: &[u8]) -> Result<Option<Fingerprint>, ArrowError> {
        let (magic, len) = self.prefix();
        if data.len() >= magic.len() && !data.starts_with(magic) {
            return Err(ArrowError::ParseError("Invalid Avro frame magic".into()));
        }
        data.get(magic.len()..len)
            .map(|bytes| wire_key(self.algorithm, bytes))
            .transpose()
    }

    fn initial_key(&self, key: Option<&Bound<PyAny>>) -> PyResult<Option<Fingerprint>> {
        if let Some(key) = key {
            return self.key(key).map(Some);
        }
        match self.inner.fingerprints().as_slice() {
            [] => Err(PyValueError::new_err(
                "schema_store must contain a writer schema",
            )),
            [key] => Ok(Some(*key)),
            _ => Ok(None),
        }
    }

    fn decoder(&self, key: Fingerprint, options: &ReadOptions) -> Result<Decoder, ArrowError> {
        let schema = self.inner.lookup(&key).ok_or_else(|| {
            ArrowError::SchemaError(format!("Unknown Avro schema fingerprint {key:?}"))
        })?;
        // Only resolve the selected writer against the requested reader schema.
        let mut store = SchemaStore::new_with_type(self.algorithm);
        store.set(key, schema.clone())?;
        options
            .builder()
            .with_writer_schema_store(store)
            .with_decoder_mode(DecoderMode::UnframedDatum)
            .build_decoder()
    }
}

#[derive(PartialEq)]
enum BatchState {
    Pending,
    NeedInput,
    Full,
    Failed,
}

/// Decode framed Avro records incrementally, one writer schema per batch.
#[pyclass(name = "AvroPushDecoder", module = "arro3.io.avro")]
pub struct AvroPushDecoder {
    store: PySchemaStore,
    options: ReadOptions,
    active: Option<(Fingerprint, Decoder)>,
    pending: BytesMut,
    // Keep the encoded batch until flush so we can recover from split records.
    consumed: usize,
    state: BatchState,
}

impl AvroPushDecoder {
    fn fill(&mut self, fixed_schema: bool) -> Result<(), ArrowError> {
        match self.state {
            BatchState::Full | BatchState::NeedInput => return Ok(()),
            BatchState::Failed => {
                return Err(ArrowError::ParseError(
                    "Avro decoder failed. Create a new decoder to resume.".into(),
                ))
            }
            BatchState::Pending => {}
        }
        // A malformed datum can leave column builders partially updated.
        self.state = BatchState::Failed;
        self.state = self.decode(fixed_schema)?;
        Ok(())
    }

    fn decode(&mut self, fixed_schema: bool) -> Result<BatchState, ArrowError> {
        let (_, prefix_len) = self.store.prefix();
        loop {
            let data = &self.pending[self.consumed..];
            let Some(key) = self.store.frame_key(data)? else {
                return Ok(BatchState::NeedInput);
            };
            let decoder = match &mut self.active {
                Some((current, decoder)) if *current == key => decoder,
                Some((current, _)) if fixed_schema => {
                    return Err(ArrowError::SchemaError(format!(
                        "Avro fingerprint {key:?} does not match {current:?}. Use AvroPushDecoder for multiple writer schemas."
                    )));
                }
                Some(_) if self.consumed > 0 => return Ok(BatchState::Full),
                _ => {
                    &mut self
                        .active
                        .insert((key, self.store.decoder(key, &self.options)?))
                        .1
                }
            };

            // The framed decoder can consume a prefix without a body. Decode one
            // datum at a time to keep the prefix and its record together.
            match decoder.decode(&data[prefix_len..]) {
                Ok(n) => {
                    self.consumed += prefix_len + n;
                    if decoder.batch_is_full() {
                        return Ok(BatchState::Full);
                    }
                }
                Err(err) if incomplete(&err) => {
                    // arrow-avro 60 can append earlier fields before discovering
                    // a short final field. Rebuild just the completed rows.
                    *decoder = self.store.decoder(key, &self.options)?;
                    let mut pos = 0;
                    while pos < self.consumed {
                        pos += prefix_len;
                        pos += decoder.decode(&self.pending[pos..self.consumed])?;
                    }
                    return Ok(BatchState::NeedInput);
                }
                Err(err) => return Err(err.into()),
            }
        }
    }

    fn drain(&mut self, eof: bool) -> Result<Option<RecordBatch>, ArrowError> {
        self.fill(false)?;
        if self.consumed == 0 {
            if eof && !self.pending.is_empty() {
                return Err(ArrowError::ParseError("Truncated Avro frame".into()));
            }
            return Ok(None);
        }
        let (_, decoder) = self
            .active
            .as_mut()
            .expect("decoded rows have a writer schema");
        self.state = BatchState::Failed;
        let batch = decoder.flush()?;
        self.pending.advance(self.consumed);
        self.consumed = 0;
        self.state = BatchState::Pending;
        Ok(batch)
    }

    fn read_batch(
        &mut self,
        file: &mut FileReader<false>,
    ) -> Result<Option<RecordBatch>, ArrowError> {
        // Grow reads with the batch so a split row does not cause quadratic
        // replay. Return a partial batch once a large chunk has been decoded.
        const MAX_CHUNK: usize = 1 << 20;
        loop {
            self.fill(true)?;
            if self.batch_is_full() || self.consumed >= MAX_CHUNK {
                return self.drain(false);
            }
            let start = self.pending.len();
            self.pending.resize(start + start.clamp(8192, MAX_CHUNK), 0);
            let n = file.read(&mut self.pending[start..])?;
            self.pending.truncate(start + n);
            if n == 0 {
                return self.drain(true);
            }
            self.state = BatchState::Pending;
        }
    }
}

fn incomplete(error: &AvroError) -> bool {
    // arrow-avro reports an unfinished variable-length integer as a parse error.
    matches!(
        error,
        AvroError::EOF(_) | AvroError::NeedMoreData(_) | AvroError::NeedMoreDataRange(_)
    ) || matches!(error, AvroError::ParseError(s) if s == "bad varint")
}

#[pymethods]
impl AvroPushDecoder {
    #[new]
    #[pyo3(signature = (
        *, schema_store, reader_schema=None, batch_size=None,
        strings="owned", strict=false, active_fingerprint=None
    ))]
    fn new(
        schema_store: &PySchemaStore,
        reader_schema: Option<String>,
        batch_size: Option<usize>,
        strings: &str,
        strict: bool,
        active_fingerprint: Option<&Bound<PyAny>>,
    ) -> PyArrowResult<Self> {
        let options = ReadOptions::new(reader_schema, batch_size, strings, strict)?;
        let active = schema_store
            .initial_key(active_fingerprint)?
            .map(|key| {
                schema_store
                    .decoder(key, &options)
                    .map(|decoder| (key, decoder))
            })
            .transpose()?;
        Ok(Self {
            store: schema_store.clone(),
            options,
            active,
            pending: BytesMut::new(),
            consumed: 0,
            state: BatchState::Pending,
        })
    }

    fn push(&mut self, data: PyBytes) -> PyArrowResult<usize> {
        let data: &[u8] = data.as_ref();
        self.pending.extend_from_slice(data);
        if self.state == BatchState::NeedInput {
            self.state = BatchState::Pending;
        }
        self.fill(false)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> PyArrowResult<Option<Arro3RecordBatch>> {
        Ok(self.drain(false)?.map(Into::into))
    }

    fn finish(&mut self) -> PyArrowResult<Option<Arro3RecordBatch>> {
        Ok(self.drain(true)?.map(Into::into))
    }

    #[getter]
    fn schema(&self) -> Option<Arro3Schema> {
        self.active
            .as_ref()
            .map(|(_, decoder)| decoder.schema().into())
    }

    #[getter]
    fn batch_size(&self) -> usize {
        self.options.batch_size
    }

    #[getter]
    fn capacity(&self) -> usize {
        if self.state == BatchState::Full {
            return 0;
        }
        self.active
            .as_ref()
            .map_or(self.batch_size(), |(_, decoder)| decoder.capacity())
    }

    fn batch_is_full(&self) -> bool {
        self.state == BatchState::Full
    }

    fn batch_is_empty(&self) -> bool {
        self.consumed == 0
    }
}

/// Read Avro frames with a single writer fingerprint as an Arrow stream.
#[pyfunction]
#[pyo3(signature = (
    file, *, schema_store, reader_schema=None, batch_size=None,
    strings="owned", strict=false, active_fingerprint=None
))]
pub fn read_avro_stream(
    mut file: FileReader<false>,
    schema_store: &PySchemaStore,
    reader_schema: Option<String>,
    batch_size: Option<usize>,
    strings: &str,
    strict: bool,
    active_fingerprint: Option<&Bound<PyAny>>,
) -> PyArrowResult<Arro3RecordBatchReader> {
    let mut decoder = AvroPushDecoder::new(
        schema_store,
        reader_schema,
        batch_size,
        strings,
        strict,
        active_fingerprint,
    )?;
    // Arrow requires a stable schema before the first batch is requested.
    if decoder.active.is_none() {
        let (_, prefix_len) = schema_store.prefix();
        let mut prefix = Vec::with_capacity(prefix_len);
        file.by_ref()
            .take(prefix_len as u64)
            .read_to_end(&mut prefix)
            .map_err(ArrowError::from)?;
        let key = schema_store.frame_key(&prefix)?.ok_or_else(|| {
            PyValueError::new_err(if prefix.is_empty() {
                "An empty stream with multiple schemas requires active_fingerprint"
            } else {
                "Truncated Avro frame prefix"
            })
        })?;
        decoder.active = Some((key, schema_store.decoder(key, &decoder.options)?));
        decoder.pending.extend_from_slice(&prefix);
    }
    let schema = decoder
        .active
        .as_ref()
        .expect("reader schema selected")
        .1
        .schema();
    Ok(export_reader(schema, move || {
        decoder.read_batch(&mut file).transpose()
    }))
}
