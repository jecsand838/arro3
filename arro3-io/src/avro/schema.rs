use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::{
    AvroSchema, Fingerprint, FingerprintAlgorithm, FingerprintStrategy, SchemaStore,
};
use arrow_schema::{ArrowError, SchemaRef};
use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};

// Resolve named types with the same reader used for framed data. An ID lets
// us resolve one schema without calculating a fingerprint or mutating a store.
pub(super) fn arrow_schema(schema: &AvroSchema) -> Result<SchemaRef, ArrowError> {
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    store.set(Fingerprint::Id(0), schema.clone())?;
    let decoder = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .build_decoder()?;
    Ok(decoder.schema())
}

fn value_error(error: ArrowError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn number(key: Fingerprint) -> u64 {
    match key {
        Fingerprint::Rabin(n) | Fingerprint::Id64(n) => n,
        Fingerprint::Id(n) => n.into(),
    }
}

/// Decode the bytes that follow the framing magic.
pub(super) fn wire_key(
    algorithm: FingerprintAlgorithm,
    bytes: &[u8],
) -> Result<Fingerprint, ArrowError> {
    fn fixed<const N: usize>(bytes: &[u8]) -> Result<[u8; N], ArrowError> {
        bytes.try_into().map_err(|_| {
            ArrowError::InvalidArgumentError(format!("Expected a {N}-byte Avro schema key"))
        })
    }
    Ok(match algorithm {
        FingerprintAlgorithm::Rabin => Fingerprint::Rabin(u64::from_le_bytes(fixed(bytes)?)),
        FingerprintAlgorithm::Id => Fingerprint::Id(u32::from_be_bytes(fixed(bytes)?)),
        FingerprintAlgorithm::Id64 => Fingerprint::Id64(u64::from_be_bytes(fixed(bytes)?)),
    })
}

/// A collection of Avro writer schemas for one framing format.
#[pyclass(name = "SchemaStore", module = "arro3.io.avro")]
pub struct PySchemaStore {
    pub(super) inner: SchemaStore,
    pub(super) algorithm: FingerprintAlgorithm,
}

impl PySchemaStore {
    fn new(algorithm: FingerprintAlgorithm) -> Self {
        Self {
            inner: SchemaStore::new_with_type(algorithm),
            algorithm,
        }
    }

    pub(super) fn key(&self, key: &Bound<'_, PyAny>) -> PyResult<Fingerprint> {
        if let Ok(bytes) = key.cast::<PyBytes>() {
            return wire_key(self.algorithm, bytes.as_bytes()).map_err(value_error);
        }
        let n = if let Ok(s) = key.cast::<PyString>() {
            let s = s.to_str()?;
            match s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                Some(hex) => u64::from_str_radix(hex, 16)?,
                None => s.parse::<u64>()?,
            }
        } else {
            key.extract::<u64>()?
        };
        Ok(match self.algorithm {
            FingerprintAlgorithm::Rabin => Fingerprint::Rabin(n),
            FingerprintAlgorithm::Id => Fingerprint::Id(u32::try_from(n).map_err(|_| {
                PyOverflowError::new_err("Confluent schema ID must fit in 32 bits")
            })?),
            FingerprintAlgorithm::Id64 => Fingerprint::Id64(n),
        })
    }
}

#[pymethods]
impl PySchemaStore {
    #[staticmethod]
    fn rabin() -> Self {
        Self::new(FingerprintAlgorithm::Rabin)
    }

    #[staticmethod]
    fn confluent() -> Self {
        Self::new(FingerprintAlgorithm::Id)
    }

    #[staticmethod]
    fn apicurio() -> Self {
        Self::new(FingerprintAlgorithm::Id64)
    }

    #[getter]
    fn key_type(&self) -> &'static str {
        match self.algorithm {
            FingerprintAlgorithm::Rabin => "rabin",
            FingerprintAlgorithm::Id => "id",
            FingerprintAlgorithm::Id64 => "id64",
        }
    }

    fn set(&mut self, key: &Bound<'_, PyAny>, schema_json: String) -> PyResult<()> {
        let key = self.key(key)?;
        let schema = AvroSchema::new(schema_json);
        arrow_schema(&schema).map_err(value_error)?;
        self.inner.set(key, schema).map_err(value_error)?;
        Ok(())
    }

    fn register(&mut self, schema_json: String) -> PyResult<u64> {
        let schema = AvroSchema::new(schema_json);
        arrow_schema(&schema).map_err(value_error)?;
        self.inner.register(schema).map(number).map_err(value_error)
    }

    fn lookup(&self, key: &Bound<'_, PyAny>) -> PyResult<Option<&str>> {
        Ok(self
            .inner
            .lookup(&self.key(key)?)
            .map(|s| s.json_string.as_str()))
    }

    fn fingerprints(&self) -> Vec<u64> {
        self.inner.fingerprints().into_iter().map(number).collect()
    }
}

/// Select the prefix written before each Avro record.
#[pyclass(name = "FingerprintStrategy", module = "arro3.io.avro", frozen)]
pub struct PyFingerprintStrategy(pub(super) FingerprintStrategy);

#[pymethods]
impl PyFingerprintStrategy {
    #[staticmethod]
    fn rabin() -> Self {
        Self(FingerprintStrategy::Rabin)
    }

    #[staticmethod]
    fn confluent(id: u32) -> Self {
        Self(FingerprintStrategy::Id(id))
    }

    #[staticmethod]
    fn apicurio(id64: u64) -> Self {
        Self(FingerprintStrategy::Id64(id64))
    }
}
