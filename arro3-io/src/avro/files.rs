use std::collections::HashSet;
use std::io::{self, BufReader, BufWriter, Read};
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatchReader;
use arrow_avro::compression::CompressionCodec;
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{AvroSchema, SchemaStore, SCHEMA_METADATA_KEY};
use arrow_avro::writer::format::{AvroFormat, AvroOcfFormat, AvroSoeFormat};
use arrow_avro::writer::WriterBuilder;
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3_arrow::error::PyArrowResult;
use pyo3_arrow::export::Arro3RecordBatchReader;
use pyo3_arrow::input::AnyRecordBatch;

use super::schema::PyFingerprintStrategy;
use super::{export_reader, ReadOptions};
use crate::utils::{FileReader, FileWriter};

// arrow-avro 60 treats EOF in an unfinished OCF block as a clean end.
// Every complete file, even an empty one, ends with the header's sync marker.
struct OcfInput {
    file: FileReader<false>,
    sync: Arc<OnceLock<[u8; 16]>>,
    tail: [u8; 16],
}

impl Read for OcfInput {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.file.read(buf)?;
        if n == 0 && !buf.is_empty() && self.sync.get().is_some_and(|s| *s != self.tail) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Truncated Avro block",
            ));
        }
        let len = n.min(self.tail.len());
        self.tail.rotate_left(len);
        self.tail[16 - len..].copy_from_slice(&buf[n - len..n]);
        Ok(n)
    }
}

/// Read an Avro Object Container File into an Arrow RecordBatchReader.
#[pyfunction]
#[pyo3(signature = (file, *, reader_schema=None, batch_size=None, strings="owned", strict=false))]
pub fn read_avro(
    file: FileReader<false>,
    reader_schema: Option<String>,
    batch_size: Option<usize>,
    strings: &str,
    strict: bool,
) -> PyArrowResult<Arro3RecordBatchReader> {
    let options = ReadOptions::new(reader_schema, batch_size, strings, strict)?;
    let sync = Arc::new(OnceLock::new());
    let input = OcfInput {
        file,
        sync: sync.clone(),
        tail: [0; 16],
    };
    let mut reader = options.builder().build(BufReader::new(input))?;
    sync.get_or_init(|| reader.avro_header().sync());
    Ok(export_reader(reader.schema(), move || reader.next()))
}

// Avro resolves fields by name. Ambiguous names and metadata that overwrites
// a generated field definition can silently change which values get written.
fn check_names(fields: &Fields) -> PyResult<()> {
    let mut names = HashSet::new();
    for field in fields {
        let name = field.name();
        if name.is_empty()
            || name.as_bytes()[0].is_ascii_digit()
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || !names.insert(name)
        {
            return Err(PyValueError::new_err(format!(
                "Invalid or duplicate Avro field name '{name}'"
            )));
        }
    }
    Ok(())
}

fn checked_schema(schema: SchemaRef) -> PyResult<Schema> {
    check_names(schema.fields())?;
    if schema.metadata.contains_key("fields") || schema.metadata.contains_key("type") {
        return Err(PyValueError::new_err(
            "Schema metadata conflicts with the Avro record definition",
        ));
    }
    for field in schema.flattened_fields() {
        if field.metadata().contains_key("type") || field.metadata().contains_key("name") {
            return Err(PyValueError::new_err(format!(
                "Field metadata conflicts with Avro field '{}'",
                field.name()
            )));
        }
        match field.data_type() {
            DataType::Struct(fields) => check_names(fields)?,
            DataType::Null if field.is_nullable() => {
                return Err(PyValueError::new_err(
                    "Cast Null columns to a concrete type before writing Avro",
                ))
            }
            _ => {}
        }
    }
    Ok(schema.as_ref().clone())
}

/// Write Arrow data to an Avro Object Container File.
#[pyfunction]
#[pyo3(signature = (data, file, *, compression="deflate"))]
pub fn write_avro(
    data: AnyRecordBatch,
    file: &Bound<PyAny>,
    compression: Option<&str>,
) -> PyArrowResult<()> {
    let codec = match compression {
        None | Some("none") => None,
        Some("deflate") => Some(CompressionCodec::Deflate),
        Some("snappy") => Some(CompressionCodec::Snappy),
        Some("zstd") => Some(CompressionCodec::ZStandard),
        Some(other) => {
            return Err(PyValueError::new_err(format!("Unknown Avro compression: {other}")).into())
        }
    };
    let reader = data.into_reader()?;
    let mut schema = checked_schema(reader.schema())?;
    if schema.fields().is_empty() {
        return Err(PyValueError::new_err("OCF output requires at least one field").into());
    }
    // arrow-avro derives the OCF header from Arrow fields. Use the same schema
    // for the encoder even if the input carries an earlier Avro schema.
    schema.metadata.remove(SCHEMA_METADATA_KEY);
    let builder = WriterBuilder::new(schema).with_compression(codec);
    write_batches::<AvroOcfFormat>(file, reader, builder, &[])
}

/// Write one Avro frame per Arrow row.
#[pyfunction]
#[pyo3(signature = (data, file, *, fingerprint_strategy, writer_schema=None))]
pub fn write_avro_stream(
    data: AnyRecordBatch,
    file: &Bound<PyAny>,
    fingerprint_strategy: &PyFingerprintStrategy,
    writer_schema: Option<String>,
) -> PyArrowResult<()> {
    let reader = data.into_reader()?;
    let mut schema = checked_schema(reader.schema())?;
    let mut required = Vec::new();
    if let Some(json) = writer_schema.or(schema.metadata.remove(SCHEMA_METADATA_KEY)) {
        // The encoder trusts scalar types and writes null slots in required
        // fields as values. Compare the Avro representations so Arrow storage
        // variants (such as Utf8View and LargeUtf8) remain interchangeable.
        let expected = decoded_schema(AvroSchema::new(json.clone()))?;
        let actual = decoded_schema(AvroSchema::try_from(&schema)?)?;
        check_names(expected.fields())?;
        if expected.fields().len() != actual.fields().len() {
            return Err(PyValueError::new_err("Avro and Arrow fields must match").into());
        }
        for field in expected.fields() {
            let i = actual.index_of(field.name())?;
            if !compatible_type(field.data_type(), actual.field(i).data_type()) {
                return Err(PyValueError::new_err(format!(
                    "Avro field '{}' expects {}, got {}",
                    field.name(),
                    field.data_type(),
                    actual.field(i).data_type()
                ))
                .into());
            }
            if !field.is_nullable() && schema.field(i).is_nullable() {
                required.push(i);
            }
        }
        schema.metadata.insert(SCHEMA_METADATA_KEY, json);
    }
    let builder = WriterBuilder::new(schema).with_fingerprint_strategy(fingerprint_strategy.0);
    write_batches::<AvroSoeFormat>(file, reader, builder, &required)
}

// The encoder binds struct children by name, even inside a list or map.
// Arrow field metadata (e.g. the Avro record name) need not be identical.
fn compatible_type(expected: &DataType, actual: &DataType) -> bool {
    let compatible = |a: &Field, b: &Field| {
        (a.is_nullable() || !b.is_nullable()) && compatible_type(a.data_type(), b.data_type())
    };
    match (expected, actual) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().all(|f| {
                    b.find(f.name())
                        .is_some_and(|(_, other)| compatible(f, other))
                })
        }
        (DataType::List(a), DataType::List(b)) | (DataType::Map(a, _), DataType::Map(b, _)) => {
            compatible(a, b)
        }
        _ => expected == actual,
    }
}

fn decoded_schema(schema: AvroSchema) -> Result<SchemaRef, ArrowError> {
    let mut store = SchemaStore::new();
    store.register(schema)?;
    let decoder = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .build_decoder()?;
    Ok(decoder.schema())
}

fn write_batches<F: AvroFormat>(
    file: &Bound<PyAny>,
    reader: Box<dyn RecordBatchReader + Send>,
    builder: WriterBuilder,
    required: &[usize],
) -> PyArrowResult<()> {
    if file.is_instance(&file.py().import("io")?.getattr("TextIOBase")?)? {
        return Err(PyTypeError::new_err("Avro output requires a binary stream").into());
    }
    let sink = BufWriter::new(file.extract::<FileWriter<false>>()?);
    file.py().detach(move || -> Result<(), ArrowError> {
        let mut writer = builder.build::<_, F>(sink)?;
        for batch in reader {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            for &i in required {
                if batch.column(i).null_count() > 0 {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Required Avro field '{}' contains nulls",
                        batch.schema().field(i).name()
                    )));
                }
            }
            writer.write(&batch)?;
        }
        writer.finish()?;
        Ok(())
    })?;
    Ok(())
}
