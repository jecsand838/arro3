use std::collections::HashSet;
use std::io::{BufReader, BufWriter};

use arrow_array::RecordBatchReader;
use arrow_avro::compression::CompressionCodec;
use arrow_avro::schema::{AvroSchema, SCHEMA_METADATA_KEY};
use arrow_avro::writer::format::{AvroFormat, AvroOcfFormat, AvroSoeFormat};
use arrow_avro::writer::WriterBuilder;
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3_arrow::error::PyArrowResult;
use pyo3_arrow::export::Arro3RecordBatchReader;
use pyo3_arrow::input::AnyRecordBatch;

use super::schema::{arrow_schema, PyFingerprintStrategy};
use super::{export_reader, reader_builder};
use crate::utils::{FileReader, FileWriter};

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
    let builder = reader_builder(reader_schema, batch_size, strings, strict)?;
    let mut reader = builder.build(BufReader::new(file))?;
    Ok(export_reader(reader.schema(), move || reader.next()))
}

// Avro resolves fields by name. Ambiguous names and metadata that overwrites
// a generated field definition can silently change which values get written.
fn check_fields(fields: &Fields, derive: bool) -> PyResult<()> {
    let mut names = HashSet::new();
    for field in fields {
        if derive
            && (field.metadata().contains_key("type") || field.metadata().contains_key("name"))
        {
            return Err(PyValueError::new_err(format!(
                "Field metadata conflicts with Avro field '{}'",
                field.name()
            )));
        }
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
        check_children(field, derive)?;
    }
    Ok(())
}

// Only record members become Avro fields. In particular the struct inside
// an Arrow map just holds a key/value pair, with arbitrary child names.
fn check_children(field: &Field, derive: bool) -> PyResult<()> {
    use DataType::*;
    match field.data_type() {
        Struct(fields) => check_fields(fields, derive),
        Map(entries, _) => {
            if let Struct(fields) = entries.data_type() {
                for child in fields {
                    check_children(child, derive)?;
                }
            }
            Ok(())
        }
        List(item)
        | LargeList(item)
        | FixedSizeList(item, _)
        | ListView(item)
        | LargeListView(item)
        | RunEndEncoded(_, item) => check_children(item, derive),
        Union(fields, _) => fields
            .iter()
            .try_for_each(|(_, child)| check_children(child, derive)),
        Null if derive && field.is_nullable() => Err(PyValueError::new_err(
            "Cast Null columns to a concrete type before writing Avro",
        )),
        _ => Ok(()),
    }
}

fn checked_schema(schema: SchemaRef, derive: bool) -> PyResult<Schema> {
    check_fields(schema.fields(), derive)?;
    if derive && (schema.metadata.contains_key("fields") || schema.metadata.contains_key("type")) {
        return Err(PyValueError::new_err(
            "Schema metadata conflicts with the Avro record definition",
        ));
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
    let mut schema = checked_schema(reader.schema(), true)?;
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
    let input = reader.schema();
    let json = writer_schema.or_else(|| input.metadata.get(SCHEMA_METADATA_KEY).cloned());
    let mut schema = checked_schema(input, json.is_none())?;
    let mut required = Vec::new();
    if let Some(json) = json {
        let writer = AvroSchema::new(json);
        let expected = arrow_schema(&writer)?;

        if expected.fields().len() != schema.fields().len() {
            return Err(PyValueError::new_err("Avro and Arrow fields must match").into());
        }
        for (i, actual) in schema.fields().iter().enumerate() {
            let field = expected.field_with_name(actual.name())?;
            if !compatible_type(field, actual) {
                return Err(PyValueError::new_err(format!(
                    "Incompatible Avro field '{}' for Arrow type {}",
                    field.name(),
                    actual.data_type()
                ))
                .into());
            }
            if !field.is_nullable() && !field.data_type().is_null() {
                required.push(i);
            }
        }
        schema
            .metadata
            .insert(SCHEMA_METADATA_KEY, writer.json_string);
    }
    let builder = WriterBuilder::new(schema).with_fingerprint_strategy(fingerprint_strategy.0);
    write_batches::<AvroSoeFormat>(file, reader, builder, &required)
}

// Compare the original Arrow fields. Deriving Avro from them first loses
// dictionary encodings and can change union branches and their metadata.
fn compatible_type(expected: &Field, actual: &Field) -> bool {
    use arrow_schema::TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
    use DataType::*;
    let child = |a: &Field, b: &Field| {
        (a.is_nullable() || a.data_type().is_null() || !b.is_nullable()) && compatible_type(a, b)
    };
    match (expected.data_type(), actual.data_type()) {
        (_, RunEndEncoded(_, values)) => compatible_type(expected, values),
        (Struct(a), Struct(b)) => {
            a.len() == b.len()
                && b.iter()
                    .all(|f| a.find(f.name()).is_some_and(|(_, other)| child(other, f)))
        }
        (
            List(a),
            List(b) | LargeList(b) | FixedSizeList(b, _) | ListView(b) | LargeListView(b),
        ) => child(a, b),
        // Arrow maps bind keys and values by position. Their field names
        // are not part of the Avro schema.
        (Map(a, _), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(a), Struct(b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(a, b)| child(a, b))
            }
            _ => false,
        },
        (Union(a, mode), Union(b, other)) => {
            mode == other
                && a.len() == b.len()
                && a.iter().zip(b.iter()).all(|((_, a), (_, b))| child(a, b))
        }
        (FixedSizeBinary(a), FixedSizeBinary(b)) => {
            let uuid = |f: &Field| f.metadata().get("logicalType").is_some_and(|t| t == "uuid");
            a == b && uuid(expected) == uuid(actual)
        }
        (Utf8, ty) => ty.is_string(),
        (Timestamp(unit, tz), Timestamp(other, zone)) => {
            tz.is_some() == zone.is_some()
                && (unit == other || matches!((unit, other), (Millisecond, Second)))
        }
        (Decimal128(p, s), Decimal256(q, t)) => p == q && s == t,
        (Time32(Millisecond), Time32(Second))
        | (Time64(Microsecond), Time64(Nanosecond))
        | (Timestamp(Millisecond, None), Date64)
        | (Binary, LargeBinary | BinaryView)
        | (Int32, Int8 | Int16 | UInt8 | UInt16)
        | (Int64, UInt32 | UInt64 | Duration(_))
        | (Float32, Float16) => true,
        (a, b) => a == b,
    }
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
                if batch.column(i).logical_null_count() > 0 {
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
