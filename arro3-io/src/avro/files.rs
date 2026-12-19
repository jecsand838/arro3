use std::io::{BufReader, BufWriter};

use arrow_array::RecordBatchReader;
use arrow_avro::compression::CompressionCodec;
use arrow_avro::schema::SCHEMA_METADATA_KEY;
use arrow_avro::writer::format::{AvroFormat, AvroOcfFormat, AvroSoeFormat};
use arrow_avro::writer::WriterBuilder;
use arrow_schema::{ArrowError, Fields};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3_arrow::error::PyArrowResult;
use pyo3_arrow::export::Arro3RecordBatchReader;
use pyo3_arrow::input::AnyRecordBatch;

use super::schema::PyFingerprintStrategy;
use super::validation::{check_batch, check_schema};
use super::{binary_reader, export_reader, reader_builder, require_binary};
use crate::utils::FileWriter;

/// Read an Avro Object Container File into an Arrow RecordBatchReader.
#[pyfunction]
#[pyo3(signature = (file, *, reader_schema=None, batch_size=None, strings="owned", strict=false))]
pub fn read_avro(
    file: &Bound<PyAny>,
    reader_schema: Option<String>,
    batch_size: Option<usize>,
    strings: &str,
    strict: bool,
) -> PyArrowResult<Arro3RecordBatchReader> {
    let builder = reader_builder(reader_schema, batch_size, strings, strict)?;
    let mut reader = builder.build(BufReader::new(binary_reader(file)?))?;
    Ok(export_reader(reader.schema(), move || reader.next()))
}

/// Write Arrow data to an Avro Object Container File.
///
/// In arrow-avro 60.2, differences in field order, nullability or encoding
/// between an embedded avro.schema and the derived header can corrupt the output.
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
    let fields = check_schema(&schema, true)?;
    let builder = WriterBuilder::new(schema.as_ref().clone()).with_compression(codec);
    write_batches::<AvroOcfFormat>(file, reader, builder, &fields)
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
    let fields = check_schema(&schema, false)?;
    let builder = WriterBuilder::new(schema).with_fingerprint_strategy(fingerprint_strategy.0);
    write_batches::<AvroSoeFormat>(file, reader, builder, &fields)
}

fn write_batches<F: AvroFormat>(
    file: &Bound<PyAny>,
    reader: Box<dyn RecordBatchReader + Send>,
    builder: WriterBuilder,
    fields: &Fields,
) -> PyArrowResult<()> {
    require_binary(file)?;
    let mut sink = BufWriter::new(file.extract::<FileWriter<false>>()?);
    let result = file.py().detach(|| -> Result<(), ArrowError> {
        let mut writer = builder.build::<_, F>(&mut sink)?;
        for batch in reader {
            let batch = batch?;
            check_batch(fields, &batch)?;
            writer.write(&batch)?;
        }
        writer.finish()?;
        Ok(())
    });
    // finish() flushes on success. Don't let BufWriter retry a failed write on drop.
    let _ = sink.into_parts();
    result?;
    Ok(())
}
