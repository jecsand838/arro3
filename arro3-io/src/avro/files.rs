use std::collections::HashSet;
use std::io::{BufReader, BufWriter};

use arrow_array::{cast::AsArray, Array, RecordBatchReader};
use arrow_avro::compression::CompressionCodec;
use arrow_avro::schema::{AvroSchema, AVRO_NAME_METADATA_KEY, SCHEMA_METADATA_KEY};
use arrow_avro::writer::format::{AvroFormat, AvroOcfFormat, AvroSoeFormat};
use arrow_avro::writer::WriterBuilder;
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema};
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

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && !name.as_bytes()[0].is_ascii_digit()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn named_type(field: &Field) -> bool {
    field
        .metadata()
        .get(AVRO_NAME_METADATA_KEY)
        .is_some_and(|name| name.split('.').all(valid_name))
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
        if !valid_name(name) || !names.insert(name) {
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
            // A null branch already represents nullability in the union.
            .filter(|(_, child)| !child.data_type().is_null())
            .try_for_each(|(_, child)| check_children(child, derive)),
        Null if derive && field.is_nullable() => Err(PyValueError::new_err(
            "Cast Null columns to a concrete type before writing Avro",
        )),
        _ => Ok(()),
    }
}

/// Write Arrow data to an Avro Object Container File.
///
/// In arrow-avro 60.2 an embedded avro.schema with a different field order
/// or nullability from the Arrow fields can corrupt the output.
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
    let schema = reader.schema();
    if schema.fields().is_empty() {
        return Err(PyValueError::new_err("OCF output requires at least one field").into());
    }
    let null_checks = check_schema(&schema, true)?;
    let builder = WriterBuilder::new(schema.as_ref().clone()).with_compression(codec);
    write_batches::<AvroOcfFormat>(file, reader, builder, &null_checks)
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
    let mut schema = reader.schema().as_ref().clone();
    if let Some(json) = writer_schema {
        schema.metadata.insert(SCHEMA_METADATA_KEY, json);
    }
    let null_checks = check_schema(&schema, !schema.metadata.contains_key(SCHEMA_METADATA_KEY))?;
    let builder = WriterBuilder::new(schema).with_fingerprint_strategy(fingerprint_strategy.0);
    write_batches::<AvroSoeFormat>(file, reader, builder, &null_checks)
}

// Collect top-level columns whose nullability must be checked against the data.
fn check_schema(schema: &Schema, derive: bool) -> PyArrowResult<Vec<usize>> {
    check_fields(schema.fields(), derive)?;
    if derive && (schema.metadata.contains_key("fields") || schema.metadata.contains_key("type")) {
        return Err(PyValueError::new_err(
            "Schema metadata conflicts with the Avro record definition",
        )
        .into());
    }
    let expected = schema
        .metadata
        .get(SCHEMA_METADATA_KEY)
        .map(|json| arrow_schema(&AvroSchema::new(json.clone())))
        .transpose()?;
    if expected
        .as_ref()
        .is_some_and(|s| s.fields().len() != schema.fields().len())
    {
        return Err(PyValueError::new_err("Avro and Arrow fields must match").into());
    }
    let mut null_checks = Vec::new();
    for (i, actual) in schema.fields().iter().enumerate() {
        let mut check = matches!(actual.data_type(), DataType::Union(..));
        if let Some(expected) = &expected {
            let field = expected.field_with_name(actual.name())?;
            if !compatible_type(field, actual, true) {
                return Err(PyValueError::new_err(format!(
                    "Incompatible Avro field '{}' for Arrow type {}",
                    field.name(),
                    actual.data_type()
                ))
                .into());
            }
            check |= !field.is_nullable() && !field.data_type().is_null();
        }
        if check {
            null_checks.push(i);
        }
    }
    Ok(null_checks)
}

// Compare the original Arrow fields. Deriving Avro from them first loses
// dictionary encodings and can change union branches and their metadata.
fn compatible_type(expected: &Field, actual: &Field, check_values: bool) -> bool {
    use arrow_schema::TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
    use DataType::*;
    if !check_values
        && actual.is_nullable()
        && !expected.is_nullable()
        && !expected.data_type().is_null()
    {
        return false;
    }
    let child = |a: &Field, b: &Field| compatible_type(a, b, false);
    match (expected.data_type(), actual.data_type()) {
        (_, RunEndEncoded(_, values)) => compatible_type(expected, values, check_values),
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
                && a.iter().zip(b.iter()).all(|((_, a), (_, b))| {
                    // Named Avro branches use their full name as the Arrow child name.
                    (!named_type(a) || a.name() == b.name()) && compatible_type(a, b, check_values)
                })
        }
        (FixedSizeBinary(a), FixedSizeBinary(b)) => {
            let uuid = |f: &Field| f.metadata().get("logicalType").is_some_and(|t| t == "uuid");
            // Both fixed and string UUIDs resolve to FixedSizeBinary(16).
            // Only the named fixed type accepts untagged binary values.
            a == b
                && if uuid(actual) {
                    uuid(expected)
                } else {
                    !uuid(expected) || named_type(expected)
                }
        }
        (Utf8, ty) => ty.is_string(),
        (Timestamp(unit, tz), Timestamp(other, zone)) => {
            tz.is_some() == zone.is_some()
                && (unit == other || matches!((unit, other), (Millisecond, Second)))
        }
        (Decimal128(p, s), Decimal256(q, t)) => p == q && s == t,
        (Interval(_), Interval(_))
        | (Time32(Millisecond), Time32(Second))
        | (Time64(Microsecond), Time64(Nanosecond))
        | (Timestamp(Millisecond, None), Date64)
        | (Binary, LargeBinary | BinaryView)
        | (Int32, Int8 | Int16 | UInt8 | UInt16)
        | (Int64, UInt32 | UInt64 | Duration(_))
        | (Float32, Float16) => true,
        (a, b) => a == b,
    }
}

fn check_nulls(column: &dyn Array, name: &str) -> Result<(), ArrowError> {
    if let Some(union) = column.as_union_opt() {
        // Only selected values matter, especially for sliced dense unions.
        if let Some(nulls) = union.logical_nulls() {
            for (&id, valid) in union.type_ids().iter().zip(nulls.iter()) {
                if !valid && !union.child(id).data_type().is_null() {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Null values in '{name}' must use the Avro null branch"
                    )));
                }
            }
        }
    } else if column.logical_null_count() > 0 {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Required Avro field '{name}' contains nulls"
        )));
    }
    Ok(())
}

fn write_batches<F: AvroFormat>(
    file: &Bound<PyAny>,
    reader: Box<dyn RecordBatchReader + Send>,
    builder: WriterBuilder,
    null_checks: &[usize],
) -> PyArrowResult<()> {
    if file.is_instance(&file.py().import("io")?.getattr("TextIOBase")?)? {
        return Err(PyTypeError::new_err("Avro output requires a binary stream").into());
    }
    let sink = BufWriter::new(file.extract::<FileWriter<false>>()?);
    file.py().detach(move || -> Result<(), ArrowError> {
        let mut writer = builder.build::<_, F>(sink)?;
        for batch in reader {
            let batch = batch?;
            for &i in null_checks {
                check_nulls(batch.column(i).as_ref(), batch.schema_ref().field(i).name())?;
            }
            writer.write(&batch)?;
        }
        writer.finish()?;
        Ok(())
    })?;
    Ok(())
}
