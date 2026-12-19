//! Match Arrow inputs against the writer schema before passing them to arrow-avro.

use std::collections::HashSet;
use std::ops::Range;

use arrow_array::{cast::AsArray, downcast_run_array, Array, ListLikeArray, RecordBatch};
use arrow_avro::schema::{AvroSchema, AVRO_NAME_METADATA_KEY, SCHEMA_METADATA_KEY};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema};
use pyo3::exceptions::PyValueError;
use pyo3::PyResult;
use pyo3_arrow::error::PyArrowResult;

use super::schema::arrow_schema;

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

// Arrow metadata values are interpreted as JSON when valid, otherwise as text.
fn metadata_conflicts(value: Option<&String>, expected: &str) -> bool {
    value.is_some_and(|s| match serde_json::from_str::<serde_json::Value>(s) {
        Ok(value) => value != expected,
        Err(_) => s != expected,
    })
}

// Avro resolves fields by name. Reject ambiguous names and metadata that
// would override a generated field definition.
fn check_fields(fields: &Fields, derive: bool) -> PyResult<()> {
    let mut names = HashSet::with_capacity(fields.len());
    for field in fields {
        let name = field.name();
        let meta = field.metadata();
        if derive && (meta.contains_key("type") || metadata_conflicts(meta.get("name"), name)) {
            return Err(PyValueError::new_err(format!(
                "Field metadata conflicts with Avro field '{name}'"
            )));
        }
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
        Map(entries, _) => match entries.data_type() {
            Struct(fields) => fields
                .iter()
                .try_for_each(|child| check_children(child, derive)),
            _ => Ok(()),
        },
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

// Resolve the writer fields once, in the same order as the Arrow columns.
pub(super) fn check_schema(schema: &Schema, ocf: bool) -> PyArrowResult<Fields> {
    let meta = schema.metadata();
    let json = meta.get(SCHEMA_METADATA_KEY);
    // The OCF header is always derived, even when the writer has a schema.
    let derive = ocf || json.is_none();
    check_fields(schema.fields(), derive)?;
    if derive && (meta.contains_key("fields") || metadata_conflicts(meta.get("type"), "record")) {
        return Err(PyValueError::new_err(
            "Schema metadata conflicts with the Avro record definition",
        )
        .into());
    }
    let Some(json) = json else {
        return Ok(schema.fields().clone());
    };
    let expected = arrow_schema(&AvroSchema::new(json.clone()))?;
    if expected.fields().len() != schema.fields().len() {
        return Err(PyValueError::new_err("Avro and Arrow fields must match").into());
    }
    let mut fields = Vec::with_capacity(schema.fields().len());
    for actual in schema.fields() {
        let field = &expected.fields()[expected.index_of(actual.name())?];
        if !compatible_type(field, actual, ocf) {
            return Err(PyValueError::new_err(format!(
                "Incompatible Avro field '{}' for Arrow type {}",
                field.name(),
                actual.data_type()
            ))
            .into());
        }
        fields.push(field.clone());
    }
    Ok(fields.into())
}

// Compare the original Arrow fields. Deriving Avro from them first loses
// dictionary encodings and can change union branches and their metadata.
fn compatible_type(expected: &Field, actual: &Field, ocf: bool) -> bool {
    use arrow_schema::TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
    use DataType::*;
    let compatible = |a: &Field, b: &Field| compatible_type(a, b, ocf);
    match (expected.data_type(), actual.data_type()) {
        (_, RunEndEncoded(_, values)) => compatible(expected, values),
        (Struct(a), Struct(b)) => {
            a.len() == b.len()
                && b.iter().all(|f| {
                    a.find(f.name())
                        .is_some_and(|(_, other)| compatible(other, f))
                })
        }
        (
            List(a),
            List(b) | LargeList(b) | FixedSizeList(b, _) | ListView(b) | LargeListView(b),
        ) => compatible(a, b),
        // Arrow maps bind keys and values by position. Their field names
        // are not part of the Avro schema.
        (Map(a, _), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(a), Struct(b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(a, b)| compatible(a, b))
            }
            _ => false,
        },
        (Union(a, mode), Union(b, other)) => {
            mode == other
                && a.len() == b.len()
                && a.iter().zip(b.iter()).all(|((_, a), (_, b))| {
                    // Named Avro branches use their full name as the Arrow child name.
                    (!named_type(a) || a.name() == b.name()) && compatible(a, b)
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
        // Framed writes take the integer width from the supplied writer schema.
        // For OCF, keep the type that the Arrow field declares in the file header.
        (Int64, ty) if !ocf && ty.is_integer() => true,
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

pub(super) fn check_batch(fields: &Fields, batch: &RecordBatch) -> Result<(), ArrowError> {
    for (field, column) in fields.iter().zip(batch.columns()) {
        check_nulls(field, column.as_ref(), 0..batch.num_rows())?;
    }
    Ok(())
}

fn has_nulls(column: &dyn Array, rows: Range<usize>) -> bool {
    column.is_nullable() && column.slice(rows.start, rows.len()).logical_null_count() != 0
}

// Arrow may declare a child nullable even when every value is present.
// Only visit values selected by the parent, including for sliced arrays.
fn check_nulls(field: &Field, column: &dyn Array, rows: Range<usize>) -> Result<(), ArrowError> {
    use DataType::*;

    // Encoding the values as runs does not change the outer field's nullability.
    let mut ty = field.data_type();
    while let RunEndEncoded(_, values) = ty {
        ty = values.data_type();
    }
    if rows.is_empty() || ty.is_null() || (field.is_nullable() && !ty.is_nested()) {
        return Ok(());
    }
    downcast_run_array!(column => {
        let start = column.get_physical_index(rows.start);
        let end = column.get_physical_index(rows.end - 1);
        return check_nulls(field, column.values().as_ref(), start..end + 1);
    } _ => {});

    if let Union(branches, _) = ty {
        let union = column.as_union();
        for i in rows {
            let id = union.type_id(i);
            let child = union.child(id);
            let offset = union.value_offset(i);
            if !child.data_type().is_null() && has_nulls(child.as_ref(), offset..offset + 1) {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "Null values in '{}' must use the Avro null branch",
                    field.name()
                )));
            }
            if child.data_type().is_nested() {
                let branch = union
                    .fields()
                    .iter()
                    .position(|(key, _)| key == id)
                    .expect("selected union branch");
                check_nulls(&branches[branch].1, child.as_ref(), offset..offset + 1)?;
            }
        }
        return Ok(());
    }

    if !field.is_nullable() && has_nulls(column, rows.clone()) {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Required Avro field '{}' contains nulls",
            field.name()
        )));
    }

    let live = rows.clone().filter(|&i| column.is_valid(i));
    match ty {
        Struct(fields) => {
            let record = column.as_struct();
            for child in fields {
                let values = record
                    .column_by_name(child.name())
                    .expect("checked field name");
                if record.null_count() == 0 {
                    check_nulls(child, values.as_ref(), rows.clone())?;
                } else {
                    for i in live.clone() {
                        check_nulls(child, values.as_ref(), i..i + 1)?;
                    }
                }
            }
        }
        List(item)
        | LargeList(item)
        | ListView(item)
        | LargeListView(item)
        | FixedSizeList(item, _) => {
            let list: &dyn ListLikeArray = match column.data_type() {
                List(_) => column.as_list::<i32>(),
                LargeList(_) => column.as_list::<i64>(),
                ListView(_) => column.as_list_view::<i32>(),
                LargeListView(_) => column.as_list_view::<i64>(),
                FixedSizeList(..) => column.as_fixed_size_list(),
                _ => unreachable!(),
            };
            for i in live {
                check_nulls(item, list.values().as_ref(), list.element_range(i))?;
            }
        }
        Map(entries, _) => {
            let map = column.as_map();
            let offsets = map.value_offsets();
            if let Struct(fields) = entries.data_type() {
                for i in live {
                    let range = offsets[i] as usize..offsets[i + 1] as usize;
                    check_nulls(&fields[1], map.values().as_ref(), range)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}
