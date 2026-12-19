use std::io::Read;

use arrow_array::RecordBatch;
use arrow_avro::reader::{Decoder, ReaderBuilder};
use arrow_avro::schema::{
    Fingerprint, FingerprintAlgorithm, SchemaStore, CONFLUENT_MAGIC, SINGLE_OBJECT_MAGIC,
};
use arrow_schema::ArrowError;
use bytes::{Buf, Bytes, BytesMut};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3_arrow::error::PyArrowResult;
use pyo3_arrow::export::{Arro3RecordBatch, Arro3RecordBatchReader, Arro3Schema};
use pyo3_bytes::PyBytes;

use super::schema::{wire_key, PySchemaStore};
use super::{binary_reader, export_reader, extract_input, reader_builder};
use crate::utils::FileReader;

impl PySchemaStore {
    fn initial_key(
        &self,
        key: Option<&Bound<PyAny>>,
        registered: &[Fingerprint],
    ) -> PyResult<Option<Fingerprint>> {
        if let Some(key) = key {
            return self.key(key).map(Some);
        }
        match registered {
            [] => Err(PyValueError::new_err(
                "schema_store must contain a writer schema",
            )),
            [key] => Ok(Some(*key)),
            _ => Ok(None),
        }
    }

    // A RecordBatchReader needs its schema before iteration. Only inspect the
    // first prefix when there is more than one possible writer.
    fn first_key(&self, file: &mut impl Read) -> PyArrowResult<(Fingerprint, Vec<u8>)> {
        let (magic, width): (&[u8], usize) = match self.algorithm {
            FingerprintAlgorithm::Rabin => (&SINGLE_OBJECT_MAGIC, 8),
            FingerprintAlgorithm::Id => (&CONFLUENT_MAGIC, 4),
            FingerprintAlgorithm::Id64 => (&CONFLUENT_MAGIC, 8),
        };
        let len = magic.len() + width;
        let mut prefix = Vec::with_capacity(len);
        file.take(len as u64)
            .read_to_end(&mut prefix)
            .map_err(ArrowError::from)?;
        if prefix.is_empty() {
            return Err(PyValueError::new_err(
                "An empty stream with multiple schemas requires active_fingerprint",
            )
            .into());
        }
        if prefix.len() != len {
            return Err(PyValueError::new_err("Truncated Avro frame prefix").into());
        }
        if !prefix.starts_with(magic) {
            return Err(PyValueError::new_err("Invalid Avro frame magic").into());
        }
        let key = wire_key(self.algorithm, &prefix[magic.len()..])?;
        Ok((key, prefix))
    }
}

enum State {
    Buffered,
    NeedInput,
    Failed,
}

/// Decode framed Avro records incrementally, one writer schema per batch.
///
/// In arrow-avro 60.2 splitting records across pushes can silently duplicate
/// array elements or map entries.
#[pyclass(name = "AvroPushDecoder", module = "arro3.io.avro")]
pub struct AvroPushDecoder {
    decoder: Decoder,
    pending: Bytes,
    state: State,
    selected: bool,
}

impl AvroPushDecoder {
    fn build(
        store: SchemaStore,
        key: Option<Fingerprint>,
        builder: ReaderBuilder,
    ) -> Result<Self, ArrowError> {
        let mut builder = builder.with_writer_schema_store(store);
        if let Some(key) = key {
            builder = builder.with_active_fingerprint(key);
        }
        Ok(Self {
            decoder: builder.build_decoder()?,
            pending: Bytes::new(),
            state: State::NeedInput,
            selected: key.is_some(),
        })
    }

    // The framed decoder owns schema changes and batch boundaries. A Python
    // caller can reuse its push buffer immediately, so keep a private copy
    // of any bytes that the decoder hasn't consumed.
    fn feed(&mut self, data: &[u8]) -> Result<(), ArrowError> {
        match self.state {
            State::Failed => {
                return Err(ArrowError::ParseError(
                    "Avro decoder failed. Create a new decoder to resume.".into(),
                ))
            }
            State::NeedInput if data.is_empty() => return Ok(()),
            _ => {}
        }
        if !data.is_empty() {
            let mut buf = BytesMut::from(std::mem::take(&mut self.pending));
            buf.extend_from_slice(data);
            self.pending = buf.freeze();
            self.state = State::Buffered;
        }
        if self.decoder.batch_is_full() {
            return Ok(());
        }
        self.state = State::Failed;
        let n = self.decoder.decode(&self.pending)?;
        self.selected |= n > 0;
        self.pending.advance(n);
        self.state = if self.decoder.batch_is_full() && !self.pending.is_empty() {
            State::Buffered
        } else {
            State::NeedInput
        };
        Ok(())
    }

    fn drain(&mut self, eof: bool) -> Result<Option<RecordBatch>, ArrowError> {
        self.feed(&[])?;
        let batch = self.decoder.flush().map_err(|err| {
            self.state = State::Failed;
            ArrowError::from(err)
        })?;
        if eof && batch.is_none() && !self.pending.is_empty() {
            self.state = State::Failed;
            return Err(ArrowError::ParseError("Truncated Avro frame".into()));
        }
        Ok(batch)
    }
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
        let builder = reader_builder(reader_schema, batch_size, strings, strict)?;
        let key =
            schema_store.initial_key(active_fingerprint, &schema_store.inner.fingerprints())?;
        Ok(Self::build(schema_store.inner.clone(), key, builder)?)
    }

    fn push(
        &mut self,
        #[pyo3(from_py_with = extract_input)] data: PyBytes,
    ) -> PyArrowResult<usize> {
        let bytes = data.as_slice();
        self.feed(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> PyArrowResult<Option<Arro3RecordBatch>> {
        Ok(self.drain(false)?.map(Into::into))
    }

    fn finish(&mut self) -> PyArrowResult<Option<Arro3RecordBatch>> {
        Ok(self.drain(true)?.map(Into::into))
    }

    #[getter]
    fn schema(&self) -> Option<Arro3Schema> {
        self.selected.then(|| self.decoder.schema().into())
    }

    #[getter]
    fn batch_size(&self) -> usize {
        self.decoder.batch_size()
    }

    #[getter]
    fn capacity(&self) -> usize {
        self.decoder.capacity()
    }

    fn batch_is_full(&self) -> bool {
        self.decoder.batch_is_full()
    }

    fn batch_is_empty(&self) -> bool {
        self.decoder.batch_is_empty()
    }
}

/// Read Avro frames with a single writer fingerprint as an Arrow stream.
///
/// In arrow-avro 60.2 records split across file reads can contain duplicate
/// array elements or map entries.
#[pyfunction]
#[pyo3(signature = (
    file, *, schema_store, reader_schema=None, batch_size=None,
    strings="owned", strict=false, active_fingerprint=None
))]
pub fn read_avro_stream(
    file: &Bound<PyAny>,
    schema_store: &PySchemaStore,
    reader_schema: Option<String>,
    batch_size: Option<usize>,
    strings: &str,
    strict: bool,
    active_fingerprint: Option<&Bound<PyAny>>,
) -> PyArrowResult<Arro3RecordBatchReader> {
    let builder = reader_builder(reader_schema, batch_size, strings, strict)?;
    let mut file = binary_reader(file)?;
    let registered = schema_store.inner.fingerprints();
    let (key, prefix) = match schema_store.initial_key(active_fingerprint, &registered)? {
        Some(key) => (key, Vec::new()),
        None => schema_store.first_key(&mut file)?,
    };
    // A single-entry store rejects changes even if two IDs have the same schema.
    let writer = schema_store.inner.lookup(&key).ok_or_else(|| {
        ArrowError::SchemaError(format!("Unknown Avro schema fingerprint {key:?}"))
    })?;
    let mut store = SchemaStore::new_with_type(schema_store.algorithm);
    store.set(key, writer.clone())?;
    let mut decoder = AvroPushDecoder::build(store, Some(key), builder)?;
    let schema = decoder.decoder.schema();
    let mut source = match file {
        // Keep the original Python buffer, including any prefix inspected above.
        FileReader::Buffer(cursor) => {
            decoder.pending = cursor.into_inner();
            decoder.state = State::Buffered;
            None
        }
        file => {
            decoder.feed(&prefix)?;
            Some(file)
        }
    };
    let mut buf = [0; 8192];
    let mut next = move || -> Result<Option<RecordBatch>, ArrowError> {
        decoder.feed(&[])?;
        while !decoder.batch_is_full() {
            let Some(file) = &mut source else { break };
            let n = file.read(&mut buf)?;
            if n == 0 {
                source = None;
                break;
            }
            decoder.feed(&buf[..n])?;
        }
        decoder.drain(source.is_none())
    };
    Ok(export_reader(schema, move || {
        next()
            .map_err(|err| reader_error(err, key, &registered))
            .transpose()
    }))
}

// The single-writer decoder reports any other key as unknown. Only add
// schema-change guidance when the original store actually knows that key.
fn reader_error(err: ArrowError, expected: Fingerprint, registered: &[Fingerprint]) -> ArrowError {
    let ArrowError::AvroError(message) = &err else {
        return err;
    };
    // arrow-avro only exposes the offending key in the diagnostic.
    if let Some(found) = message.strip_prefix("Parser error: Unknown fingerprint: ") {
        if registered.iter().any(|key| format!("{key:?}") == found) {
            return ArrowError::SchemaError(format!(
                "Expected Avro fingerprint {expected:?}, got {found}. Use AvroPushDecoder for multiple writer schemas."
            ));
        }
    }
    err
}
