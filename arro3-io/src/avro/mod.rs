use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::AvroSchema;
use arrow_schema::{ArrowError, SchemaRef};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3_arrow::export::Arro3RecordBatchReader;
use pyo3_arrow::PyRecordBatchReader;

mod files;
mod schema;
mod stream;

pub fn register(m: &Bound<PyModule>) -> PyResult<()> {
    let py = m.py();
    let avro = PyModule::new(py, "arro3.io.avro")?;
    avro.add_class::<schema::PySchemaStore>()?;
    avro.add_class::<schema::PyFingerprintStrategy>()?;
    avro.add(
        "fingerprint",
        py.get_type::<schema::PyFingerprintStrategy>(),
    )?;
    avro.add_class::<stream::AvroPushDecoder>()?;
    m.add("avro", &avro)?;
    py.import("sys")?
        .getattr("modules")?
        .set_item("arro3.io.avro", avro)?;
    m.add_wrapped(wrap_pyfunction!(files::read_avro))?;
    m.add_wrapped(wrap_pyfunction!(files::write_avro))?;
    m.add_wrapped(wrap_pyfunction!(stream::read_avro_stream))?;
    m.add_wrapped(wrap_pyfunction!(files::write_avro_stream))?;
    Ok(())
}

// After a decode error the upstream reader may have a partially built batch.
// End the Arrow stream after reporting the error once.
fn export_reader(
    schema: SchemaRef,
    mut next: impl FnMut() -> Option<Result<RecordBatch, ArrowError>> + Send + 'static,
) -> Arro3RecordBatchReader {
    let mut done = false;
    let batches = std::iter::from_fn(move || {
        if done {
            return None;
        }
        let batch = next();
        done = !matches!(batch, Some(Ok(_)));
        batch
    });
    let reader = RecordBatchIterator::new(batches, schema);
    PyRecordBatchReader::new(Box::new(reader)).into()
}

struct ReadOptions {
    reader_schema: Option<AvroSchema>,
    batch_size: usize,
    utf8_view: bool,
    strict: bool,
}

impl ReadOptions {
    fn new(
        reader_schema: Option<String>,
        batch_size: Option<usize>,
        strings: &str,
        strict: bool,
    ) -> PyResult<Self> {
        if batch_size == Some(0) {
            return Err(PyValueError::new_err("batch_size must be positive"));
        }
        let utf8_view = match strings {
            "owned" => false,
            "view" => true,
            _ => return Err(PyValueError::new_err("strings must be 'owned' or 'view'")),
        };
        Ok(Self {
            reader_schema: reader_schema.map(AvroSchema::new),
            batch_size: batch_size.unwrap_or(1024),
            utf8_view,
            strict,
        })
    }

    fn builder(&self) -> ReaderBuilder {
        let mut builder = ReaderBuilder::new()
            .with_utf8_view(self.utf8_view)
            .with_strict_mode(self.strict)
            .with_batch_size(self.batch_size);
        if let Some(schema) = &self.reader_schema {
            builder = builder.with_reader_schema(schema.clone());
        }
        builder
    }
}
