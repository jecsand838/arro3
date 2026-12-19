import struct
import sysconfig
from functools import partial
from io import BytesIO, TextIOWrapper

import pyarrow as pa
import pytest
from arro3.core import RecordBatch, RecordBatchReader, Table
from arro3.io import read_avro_stream, write_avro_stream
from arro3.io.avro import AvroPushDecoder, SchemaStore, fingerprint

from .avro_helpers import (
    KnownAvroFailure,
    assert_avro_result,
    assert_truncated,
    known_avro_error,
)

LONG = '{"type":"record","name":"Event","fields":[{"name":"x","type":"long"}]}'
PAIR = '{"type":"record","name":"Event","fields":[{"name":"x","type":"long"},{"name":"s","type":"string"}]}'
HEADER = b"\x00\x00\x00\x00\x07"
# Confluent ID 7, long 300 and the UTF-8 string "abc".
ROW = HEADER + b"\xd8\x04\x06abc"


def encode(table, schema):
    out = BytesIO()
    write_avro_stream(
        table, out, fingerprint_strategy=fingerprint.confluent(7), writer_schema=schema
    )
    return out.getvalue()


def store_for_pair():
    store = SchemaStore.confluent()
    store.set(7, PAIR)
    return store


@pytest.mark.parametrize(
    "mode, key",
    [("rabin", None), ("confluent", 7), ("apicurio", 7_000_000_000_001)],
)
def test_framed_round_trip(mode, key):
    store = getattr(SchemaStore, mode)()
    if key is None:
        key = store.register(LONG)
        strategy = fingerprint.rabin()
    else:
        store.set(key, LONG)
        strategy = getattr(fingerprint, mode)(key)
    data = pa.table(
        {"x": [0, -1, 300, 4, 5]},
        schema=pa.schema([pa.field("x", pa.int64(), nullable=False)]),
    )
    file = BytesIO()
    write_avro_stream(
        data.to_reader(2), file, fingerprint_strategy=strategy, writer_schema=LONG
    )
    frames = file.getvalue()

    reader = read_avro_stream(frames, schema_store=store, batch_size=2)
    assert isinstance(reader, RecordBatchReader)
    assert pa.schema(reader.schema) == data.schema
    batches = [pa.record_batch(b) for b in reader]
    assert [len(b) for b in batches] == [2, 2, 1]
    assert pa.Table.from_batches(batches) == data

    decoder = AvroPushDecoder(schema_store=store, batch_size=2)
    assert decoder.batch_is_empty()
    assert decoder.capacity == decoder.batch_size == 2
    assert decoder.push(memoryview(frames)) == len(frames)
    assert decoder.batch_is_full()
    assert decoder.capacity == 0
    assert [pa.record_batch(b) for b in iter(decoder.flush, None)] == batches
    assert decoder.finish() is None


STREAM_ERROR = "C Data interface error: Cannot get next batch from input stream. Error code: 22. Producer error: "
BAD_VARINT = "Avro error: Parser error: bad varint"
ROW_COUNT = "Invalid argument error: all columns in a record batch must have the specified row count"
SPLIT_VARINT = pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 rejects split varints",
)
PARTIAL_ROW = pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 retains partially decoded columns",
)


def split_case(i):
    offset = i % len(ROW) - len(HEADER)
    if offset in (1, 2):  # In the long or just before the string length.
        return pytest.param(i, "push", id=str(i), marks=SPLIT_VARINT)
    if offset > 2:
        # Flush fails as soon as a complete row accompanies a partial one.
        flush = "first" if i > len(ROW) else "second"
        return pytest.param(i, flush, id=str(i), marks=PARTIAL_ROW)
    return pytest.param(i, None, id=str(i))


@pytest.mark.parametrize("i, failure", [split_case(i) for i in range(2 * len(ROW) + 1)])
def test_push_every_split(i, failure):
    frames = ROW * 2
    decoder = AvroPushDecoder(schema_store=store_for_pair())
    rows = []
    for part, chunk in (("first", frames[:i]), ("second", frames[i:])):
        with known_avro_error(BAD_VARINT, when=failure == "push" and part == "first"):
            accepted = decoder.push(chunk)
        assert accepted == len(chunk)
        with known_avro_error(ROW_COUNT, when=failure == part):
            batch = decoder.flush()
        if batch is not None:
            assert isinstance(batch, RecordBatch)
            rows.extend(pa.record_batch(batch).to_pylist())
        assert decoder.flush() is None
    assert decoder.finish() is None
    assert rows == [{"x": 300, "s": "abc"}] * 2


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 duplicates the first item of a split collection",
)
@pytest.mark.parametrize(
    "avro_type, first, second, expected",
    [
        ('{"type":"array","items":"float"}', struct.pack("<f", 10), b"", [10.0, 20.0]),
        (
            '{"type":"map","values":"float"}',
            b"\x02a" + struct.pack("<f", 10) + b"\x02",
            b"b",
            [("a", 10.0), ("b", 20.0)],
        ),
    ],
    ids=["array", "map"],
)
def test_split_collection(avro_type, first, second, expected):
    store = SchemaStore.confluent()
    store.set(7, LONG.replace('"long"', avro_type))
    start = HEADER + b"\x04" + first
    end = second + struct.pack("<f", 20) + b"\x00"
    contiguous = pa.table(read_avro_stream(start + end, schema_store=store))
    assert contiguous["x"].to_pylist() == [expected]

    decoder = AvroPushDecoder(schema_store=store)
    decoder.push(start)
    assert decoder.flush() is None
    decoder.push(end)
    result = pa.record_batch(decoder.finish())
    assert result.schema == contiguous.schema
    assert_avro_result(
        result.column(0).to_pylist(),
        [expected],
        known_failure=[[expected[0], expected[0]]],
    )


@pytest.mark.parametrize("mode", ["rabin", "confluent", "apicurio"])
def test_schema_changes(mode):
    store = getattr(SchemaStore, mode)()
    if mode == "rabin":
        first, second = store.register(PAIR), store.register(LONG)
        prefix, fmt = b"\xc3\x01", "<Q"
    else:
        first, second = 7, 8
        store.set(first, PAIR)
        store.set(second, LONG)
        prefix, fmt = b"\x00", ">I" if mode == "confluent" else ">Q"
    row = prefix + struct.pack(fmt, first) + ROW[len(HEADER) :]
    frames = row + prefix + struct.pack(fmt, second) + b"\x02" + row
    decoder = AvroPushDecoder(schema_store=store)
    assert decoder.schema is None
    decoder.push(frames)
    assert decoder.batch_is_full()
    assert decoder.capacity == 0
    assert pa.schema(decoder.schema).names == ["x", "s"]
    batches = [pa.record_batch(b).to_pylist() for b in iter(decoder.finish, None)]
    assert batches == [[{"x": 300, "s": "abc"}], [{"x": 1}], [{"x": 300, "s": "abc"}]]

    reader = read_avro_stream(frames, schema_store=store)
    assert pa.schema(reader.schema).names == ["x", "s"]
    with pytest.raises(
        Exception, match=f"fingerprint.*{first}.*{second}.*AvroPushDecoder"
    ):
        reader.read_all()


@pytest.mark.parametrize("source", [bytes, BytesIO])
def test_change_id_same_schema(source):
    store = store_for_pair()
    store.set(8, PAIR)
    frames = ROW + ROW.replace(HEADER, b"\x00\x00\x00\x00\x08")
    reader = read_avro_stream(source(frames), schema_store=store, batch_size=1)
    assert reader.read_next_batch().num_rows == 1
    with pytest.raises(Exception, match="fingerprint.*7.*8.*AvroPushDecoder"):
        reader.read_next_batch()


@pytest.mark.parametrize("size", [len(ROW), pytest.param(1, marks=SPLIT_VARINT)])
def test_short_reads_and_view(size):
    class SlowFile(BytesIO):
        def read(self, n=-1):
            return super().read(min(size, n))

    file = SlowFile(ROW * 3)
    reader = read_avro_stream(
        file, schema_store=store_for_pair(), strings="view", batch_size=2
    )
    assert file.tell() < len(ROW) * 3
    assert pa.schema(reader.schema).field("s").type == pa.string_view()
    with known_avro_error(STREAM_ERROR + BAD_VARINT, when=size == 1):
        first = reader.read_next_batch()
    batch = pa.record_batch(first)
    assert file.tell() == len(ROW) * 2
    assert batch.column("s").type == pa.string_view()
    assert batch.to_pylist() == [{"x": 300, "s": "abc"}] * 2
    assert reader.read_next_batch().num_rows == 1


def test_reader_schema_and_snapshot():
    store = store_for_pair()
    reader = read_avro_stream(ROW, schema_store=store, reader_schema=LONG, strict=True)
    assert pa.table(reader).to_pydict() == {"x": [300]}
    decoder = AvroPushDecoder(schema_store=store)
    store.set(8, LONG)
    with pytest.raises(Exception, match="8"):
        decoder.push(b"\x00\x00\x00\x00\x08\x02")


@pytest.mark.parametrize(
    "size",
    [
        *range(1, len(HEADER)),
        pytest.param(
            len(HEADER),
            marks=pytest.mark.xfail(
                strict=True,
                raises=KnownAvroFailure,
                reason="arrow-avro 60.2 exposes no end-of-input check for a prefix without a body",
            ),
        ),
        *range(len(HEADER) + 1, len(ROW)),
    ],
)
@pytest.mark.parametrize("push", [False, True])
def test_truncated_frame(size, push):
    frames = ROW + ROW[:size]
    store = store_for_pair()
    if push:
        decoder = AvroPushDecoder(schema_store=store, batch_size=1)
        decoder.push(frames)
        assert decoder.flush().num_rows == 1
        finish = decoder.finish
    else:
        reader = read_avro_stream(frames, schema_store=store, batch_size=1)
        assert reader.read_next_batch().num_rows == 1
        finish = partial(next, reader, None)
    assert_truncated(finish, match="Truncated|bad varint")


def test_empty_stream_and_bad_keys():
    store = store_for_pair()
    assert read_avro_stream(b"", schema_store=store).read_all().num_rows == 0
    store.set(8, LONG)
    with pytest.raises(Exception, match="active_fingerprint"):
        read_avro_stream(b"", schema_store=store)
    reader = read_avro_stream(b"", schema_store=store, active_fingerprint=8)
    assert pa.schema(reader.schema).names == ["x"]
    with pytest.raises(Exception, match="fingerprint.*8.*7.*AvroPushDecoder"):
        read_avro_stream(ROW, schema_store=store, active_fingerprint=8).read_all()
    with pytest.raises(Exception, match="magic"):
        read_avro_stream(b"bad framing", schema_store=store).read_all()
    with pytest.raises(Exception, match="9"):
        read_avro_stream(b"\x00\x00\x00\x00\x09\x02", schema_store=store).read_all()
    with pytest.raises(ValueError, match="batch_size"):
        AvroPushDecoder(schema_store=store, batch_size=0)


def test_text_input():
    store = SchemaStore.confluent()
    store.set(7, LONG)
    data = HEADER + b"\r"  # Newline translation would turn -7 into 5.
    assert (
        pa.table(read_avro_stream(BytesIO(data), schema_store=store))["x"][0].as_py()
        == -7
    )
    source = TextIOWrapper(BytesIO(data), encoding="utf-8")
    with pytest.raises(TypeError, match="binary"):
        read_avro_stream(source, schema_store=store)
    assert source.tell() == 0


def test_exhausted_reader_releases_buffer():
    data = bytearray(ROW)
    reader = read_avro_stream(data, schema_store=store_for_pair())
    assert [batch.num_rows for batch in reader] == [1]
    data.clear()


def test_signed_byte_buffer():
    data = pa.py_buffer(ROW)
    store = store_for_pair()
    reader = read_avro_stream(data, schema_store=store)
    decoder = AvroPushDecoder(schema_store=store)
    assert decoder.push(data) == len(ROW)
    assert pa.record_batch(decoder.finish()) == pa.record_batch(next(reader))


def test_unknown_key_terminates_reader():
    data = bytearray(b"\x00\x00\x00\x00\x09\x00")
    reader = read_avro_stream(data, schema_store=store_for_pair())
    with pytest.raises(Exception, match="Unknown fingerprint.*9") as error:
        reader.read_next_batch()
    assert "AvroPushDecoder" not in str(error.value)
    data.clear()
    with pytest.raises(StopIteration):
        reader.read_next_batch()


def test_unknown_later_id_is_not_a_registered_change():
    store = store_for_pair()
    store.set(8, LONG)
    reader = read_avro_stream(ROW + b"\x00\x00\x00\x00\x09\x02", schema_store=store)
    store.set(9, LONG)  # The reader uses the original snapshot.
    with pytest.raises(Exception, match="Unknown fingerprint.*9") as error:
        reader.read_all()
    assert "AvroPushDecoder" not in str(error.value)


@pytest.mark.parametrize(
    "source",
    [
        "buffer",
        pytest.param("file", marks=PARTIAL_ROW),
        pytest.param("push", marks=PARTIAL_ROW),
    ],
)
def test_large_record(source):
    text = "🦀" * 20_000
    table = pa.table({"x": [-826], "s": [text]})
    file = BytesIO()
    write_avro_stream(
        table, file, fingerprint_strategy=fingerprint.confluent(7), writer_schema=PAIR
    )
    frames = file.getvalue()
    if source == "push":
        decoder = AvroPushDecoder(schema_store=store_for_pair())
        for pos in range(0, len(frames), 5000):
            decoder.push(frames[pos : pos + 5000])
        with known_avro_error(ROW_COUNT):
            batch = decoder.finish()
        result = pa.record_batch(batch)
    else:
        data = frames if source == "buffer" else BytesIO(frames)
        reader = read_avro_stream(data, schema_store=store_for_pair())
        with known_avro_error(
            STREAM_ERROR + ROW_COUNT, when=source == "file", error_type=pa.ArrowInvalid
        ):
            result = pa.table(reader)
    assert result.to_pylist() == table.to_pylist()


def test_decoder_after_bad_datum():
    decoder = AvroPushDecoder(schema_store=store_for_pair())
    # A negative string length after a complete row and the next row's first field.
    with pytest.raises(Exception, match="offset overflow"):
        decoder.push(ROW + HEADER + b"\x02\x01")
    with pytest.raises(Exception, match="failed"):
        decoder.flush()


def test_derived_stream_schema():
    store = SchemaStore.confluent()
    store.set(7, LONG.replace('"long"', '["null","long"]'))
    table = pa.table({"x": [1, None]})
    file = BytesIO()
    write_avro_stream(table, file, fingerprint_strategy=fingerprint.confluent(7))
    assert pa.table(read_avro_stream(file.getvalue(), schema_store=store)) == table


def test_invalid_utf8_during_flush():
    decoder = AvroPushDecoder(schema_store=store_for_pair())
    decoder.push(HEADER + b"\x02\x02\xff")
    with pytest.raises(Exception, match="(?i)utf"):
        decoder.flush()
    with pytest.raises(Exception, match="failed"):
        decoder.finish()


def test_nested_record_names_and_field_order():
    schema = """{"type":"record","name":"Outer","fields":[
        {"name":"items","type":{"type":"array","items":["null",
            {"type":"record","name":"Item","fields":[
                {"name":"b","type":["null","string"]},
                {"name":"a","type":["null","long"]}
            ]}
        ]}}
    ]}"""
    store = SchemaStore.rabin()
    store.register(schema)
    table = pa.table({"items": [[{"a": 42, "b": "text"}, None]]})
    file = BytesIO()
    write_avro_stream(
        table, file, fingerprint_strategy=fingerprint.rabin(), writer_schema=schema
    )
    assert (
        pa.table(read_avro_stream(file.getvalue(), schema_store=store)).to_pylist()
        == table.to_pylist()
    )


@pytest.mark.parametrize(
    "avro_type, values, payload",
    [
        (
            '{"type":"array","items":"long"}',
            pa.array([[1, 2], [None]]),
            b"\x04\x02\x04\x00",
        ),
        (
            '{"type":"record","name":"Item","fields":[{"name":"a","type":"long"}]}',
            pa.array([{"a": 2}, {"a": None}]),
            b"\x04",
        ),
        (
            '{"type":"map","values":"long"}',
            pa.array(
                [[("k", 2)], [("k", None)]], type=pa.map_(pa.string(), pa.int64())
            ),
            b"\x02\x02k\x04\x00",
        ),
    ],
)
def test_required_children(avro_type, values, payload):
    schema = LONG.replace('"long"', avro_type)
    # Arrow infers nullable children. Only the second row has a null.
    table = pa.table({"x": values})
    assert encode(table.slice(0, 1), schema) == HEADER + payload
    with pytest.raises(Exception, match="contains nulls"):
        encode(table.slice(1), schema)


def test_null_parent_masks_required_child():
    values = pa.StructArray.from_arrays(
        [pa.array([None, 2])], names=["a"], mask=pa.array([True, False])
    )
    schema = LONG.replace(
        '"long"',
        '["null",{"type":"record","name":"Item","fields":[{"name":"a","type":"long"}]}]',
    )
    assert (
        encode(pa.table({"x": values}), schema)
        == HEADER + b"\x00" + HEADER + b"\x02\x04"
    )


def test_required_child_in_derived_schema():
    item = pa.field("item", pa.int64(), nullable=False)
    table = pa.table({"x": pa.array([[None]], type=pa.large_list(item))})
    with pytest.raises(Exception, match="contains nulls"):
        encode(table, None)


def test_nested_union_selection():
    union = pa.UnionArray.from_dense(
        pa.array([4, 6, 8, 6], pa.int8()),
        pa.array([0, 0, 0, 1], pa.int32()),
        [pa.nulls(1), pa.array([1, None]), pa.array(["a"])],
        type_codes=[4, 6, 8],
    )
    table = pa.table({"x": pa.ListArray.from_arrays([0, 3, 4], union)})
    schema = LONG.replace('"long"', '{"type":"array","items":["null","long","string"]}')
    assert (
        encode(table.slice(0, 1), schema) == HEADER + b"\x06\x00\x02\x02\x04\x02a\x00"
    )
    with pytest.raises(Exception, match="null branch"):
        encode(table.slice(1), schema)
    with pytest.raises(Exception, match="null branch"):
        encode(table.slice(1), None)


def test_union_branch_with_logical_null():
    runs = pa.RunEndEncodedArray.from_arrays(
        pa.array([1], pa.int16()), pa.array([None], pa.int64())
    )
    union = pa.UnionArray.from_dense(
        pa.array([1], pa.int8()),
        pa.array([0], pa.int32()),
        [pa.nulls(0), runs, pa.array([], pa.string())],
    )
    with pytest.raises(Exception, match="null branch"):
        encode(
            pa.table({"x": union}), LONG.replace('"long"', '["null","long","string"]')
        )


@pytest.mark.parametrize(
    "dtype", [pa.int8(), pa.int16(), pa.int32(), pa.uint8(), pa.uint16(), pa.uint32()]
)
def test_write_integers_as_long(dtype):
    signed = pa.types.is_signed_integer(dtype)
    limit = 1 << (dtype.bit_width - 1 if signed else dtype.bit_width)
    values = [-limit if signed else 0, 42, limit - 1]
    data = encode(pa.table({"x": pa.array(values, dtype)}), LONG)
    store = SchemaStore.confluent()
    store.set(7, LONG)
    result = pa.table(read_avro_stream(data, schema_store=store))
    assert result["x"].type == pa.int64()
    assert result["x"].to_pylist() == values


def test_integer_widening_in_list():
    schema = LONG.replace('"long"', '{"type":"array","items":"long"}')
    values = pa.array([[-1, 42]], type=pa.list_(pa.int32()))
    assert encode(pa.table({"x": values}), schema) == HEADER + b"\x04\x01\x54\x00"


def test_integer_narrowing_is_rejected():
    with pytest.raises(ValueError, match="Incompatible Avro field"):
        encode(pa.table({"x": [1 << 32]}), LONG.replace('"long"', '"int"'))


def test_required_field_checks_logical_nulls():
    runs = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3, 5], pa.int16()), pa.array([1, None, 3])
    )
    table = pa.table({"x": runs})
    with pytest.raises(Exception, match="Required Avro field 'x' contains nulls"):
        encode(table, LONG)
    required = pa.schema([pa.field("x", runs.type, nullable=False)])
    with pytest.raises(Exception, match="Required Avro field 'x' contains nulls"):
        encode(pa.table({"x": runs}, schema=required), None)
    nullable = LONG.replace('"long"', '["null","long"]')
    store = SchemaStore.confluent()
    store.set(7, nullable)
    result = read_avro_stream(encode(table, nullable), schema_store=store)
    assert pa.table(result).to_pydict() == table.to_pydict()


def test_union_reader_as_writer_input():
    schema = LONG.replace('"long"', '["long","string"]')
    store = SchemaStore.confluent()
    store.set(7, schema)
    data = HEADER + b"\x00\x02" + HEADER + b"\x02\x06abc"
    assert encode(read_avro_stream(data, schema_store=store), schema) == data


@pytest.mark.parametrize(
    "branch, payload",
    [
        ('"type":"record","fields":[{"name":"v","type":"long"}]', b"\x02"),
        ('"type":"fixed","size":2', b"ab"),
        ('"type":"enum","symbols":["one","two"]', b"\x00"),
    ],
)
def test_named_union_branch_order(branch, payload):
    credit = f'{{"name":"Entry","namespace":"credit",{branch}}}'
    debit = f'{{"name":"Entry","namespace":"debit",{branch}}}'
    schema = LONG.replace('"long"', f"[{credit},{debit}]")
    store = SchemaStore.confluent()
    store.set(7, schema)
    data = HEADER + b"\x00" + payload
    table = pa.table(read_avro_stream(data, schema_store=store))
    assert encode(table, schema) == data

    swapped = LONG.replace('"long"', f"[{debit},{credit}]")
    with pytest.raises(ValueError, match="Incompatible Avro field 'x'"):
        encode(table, swapped)


def test_dictionary_as_enum():
    schema = LONG.replace(
        '"long"', '{"type":"enum","name":"Color","symbols":["red","green"]}'
    )
    table = pa.table({"x": pa.array(["red", "green"]).dictionary_encode()})
    assert encode(table, schema) == HEADER + b"\x00" + HEADER + b"\x02"


def test_explicit_schema_ignores_unrelated_arrow_metadata():
    field = pa.field("x", pa.int64(), metadata={"name": "label"})
    schema = pa.schema([field], metadata={"type": "example"})
    assert encode(pa.table({"x": [1]}, schema=schema), LONG) == HEADER + b"\x02"


def test_uuid_and_fixed_have_distinct_encodings():
    string_uuid = LONG.replace('"long"', '{"type":"string","logicalType":"uuid"}')
    fixed = LONG.replace('"long"', '{"type":"fixed","name":"Id","size":16}')
    fixed_uuid = fixed.replace('"size":16', '"size":16,"logicalType":"uuid"')
    value = bytes(range(16))
    plain = pa.table({"x": pa.array([value], type=pa.binary(16))})
    field = pa.field("x", pa.binary(16), metadata={"logicalType": "uuid"})
    tagged = pa.table({"x": [value]}, schema=pa.schema([field]))
    assert encode(plain, fixed) == HEADER + value
    assert encode(plain, fixed_uuid) == HEADER + value
    assert (
        encode(tagged, string_uuid)
        == HEADER + b"\x48" + b"00010203-0405-0607-0809-0a0b0c0d0e0f"
    )
    with pytest.raises(ValueError, match="x"):
        encode(plain, string_uuid)
    # A custom string property does not make the type an Avro fixed.
    with pytest.raises(ValueError, match="Incompatible Avro field 'x'"):
        encode(plain, string_uuid.replace('"uuid"', '"uuid","avro.name":"Fake"'))
    with pytest.raises(ValueError, match="x"):
        encode(tagged, fixed)


def test_malformed_varint_fails_without_waiting_for_eof():
    store = SchemaStore.confluent()
    store.set(7, LONG)
    data = HEADER + b"\x80" * 10
    with pytest.raises(Exception, match="varint"):
        AvroPushDecoder(schema_store=store).push(data)
    file = BytesIO(data + (HEADER + b"\x02") * 20000)
    with pytest.raises(Exception, match="varint"):
        read_avro_stream(file, schema_store=store).read_all()
    assert file.tell() < len(file.getvalue())


def test_reader_stops_at_eof():
    class CloseOnEof(BytesIO):
        def read(self, n=-1):
            data = super().read(n)
            if not data:
                self.close()
            return data

    reader = read_avro_stream(CloseOnEof(ROW), schema_store=store_for_pair())
    assert reader.read_all().num_rows == 1


def test_reader_alias_and_default():
    schema = """{"type":"record","name":"Event","fields":[
        {"name":"renamed","aliases":["x"],"type":"long"},
        {"name":"added","type":"long","default":2}
    ]}"""
    reader = read_avro_stream(ROW, schema_store=store_for_pair(), reader_schema=schema)
    assert pa.table(reader).to_pydict() == {"renamed": [300], "added": [2]}


def test_large_buffer_with_multiple_schema_ids():
    store = store_for_pair()
    store.set(8, LONG)
    # This is a single contiguous input buffer, even when it spans many batches.
    reader = read_avro_stream(
        memoryview(ROW * 2000), schema_store=store, batch_size=300
    )
    assert [batch.num_rows for batch in reader] == [300] * 6 + [200]


def test_short_reads_with_split_prefixes():
    class ShortReads(BytesIO):
        def read(self, n=-1):
            return super().read(min(n, 2 if self.tell() == 0 else len(ROW)))

    file = ShortReads(ROW * 2000)
    reader = read_avro_stream(file, schema_store=store_for_pair(), batch_size=1000)
    assert [batch.num_rows for batch in reader] == [1000, 1000]


def test_push_accepts_reusable_buffers():
    decoder = AvroPushDecoder(schema_store=store_for_pair(), batch_size=1)
    chunk = bytearray(ROW * 2)
    decoder.push(memoryview(chunk))
    chunk[-3:] = b"xyz"
    chunk.clear()
    assert [
        pa.record_batch(b).column("s")[0].as_py() for b in iter(decoder.finish, None)
    ] == ["abc", "abc"]


@pytest.mark.parametrize(
    "arrow_type, avro_type, encoded",
    [
        (
            pa.timestamp("us", tz="UTC"),
            '{"type":"long","logicalType":"timestamp-micros"}',
            b"\x02",
        ),
        (pa.time32("s"), '{"type":"int","logicalType":"time-millis"}', b"\xd0\x0f"),
        (
            pa.timestamp("s"),
            '{"type":"long","logicalType":"local-timestamp-millis"}',
            b"\xd0\x0f",
        ),
    ],
)
def test_temporal_writer_types(arrow_type, avro_type, encoded):
    schema = LONG.replace('"long"', avro_type)
    table = pa.table({"x": pa.array([1], type=arrow_type)})
    assert encode(table, schema) == HEADER + encoded


@pytest.mark.skipif(
    sysconfig.get_config_var("Py_GIL_DISABLED"), reason="nanoarrow enables the GIL"
)
def test_avro_duration_intervals():
    import nanoarrow as na

    schema = LONG.replace(
        '"long"', '{"type":"fixed","name":"Span","size":12,"logicalType":"duration"}'
    )
    months = Table({"x": na.Array([2], na.interval_months())})
    days = Table({"x": na.Array([(3, 4)], na.interval_day_time())})
    assert encode(months, schema) == HEADER + b"\x02" + bytes(11)
    assert encode(days, schema) == HEADER + bytes(4) + b"\x03\0\0\0\x04\0\0\0"


def test_explicit_null_field():
    schema = PAIR.replace('"long"', '"null"')
    table = pa.table({"x": pa.nulls(1), "s": ["abc"]})
    assert encode(table, schema) == HEADER + b"\x06abc"


def test_duplicate_nested_writer_field():
    schema = LONG.replace(
        '"long"',
        """{"type":"record","name":"Inner","fields":[
        {"name":"a","type":["null","long"]},
        {"name":"a","type":["null","long"]}
    ]}""",
    )
    with pytest.raises(ValueError, match="Avro field"):
        encode(pa.table({"x": [{"a": 1, "b": 2}]}), schema)


def test_map_child_names_are_local_to_arrow():
    dtype = pa.map_(
        pa.field("key a", pa.string(), False), pa.field("value a", pa.int64())
    )
    table = pa.table({"x": pa.array([[("one", 1)]], type=dtype)})
    schema = LONG.replace('"long"', '{"type":"map","values":["null","long"]}')
    assert encode(table, schema) == HEADER + b"\x02\x06one\x02\x02\x00"


@pytest.mark.parametrize(
    "strings",
    [
        "owned",
        pytest.param(
            "view",
            marks=pytest.mark.xfail(
                strict=True,
                raises=KnownAvroFailure,
                reason="arrow-avro 60.2 promotes bytes to Utf8 instead of Utf8View",
            ),
        ),
    ],
)
def test_bytes_to_string_promotion(strings):
    store = SchemaStore.confluent()
    store.set(7, LONG.replace('"long"', '"bytes"'))
    reader = read_avro_stream(
        HEADER + b"\x06abc",
        schema_store=store,
        reader_schema=LONG.replace('"long"', '"string"'),
        strings=strings,
    )
    expected = pa.string_view() if strings == "view" else pa.string()
    assert pa.schema(reader.schema).field("x").type == expected
    with known_avro_error(
        STREAM_ERROR
        + "Invalid argument error: column types must match schema types, expected Utf8View but found Utf8 at column index 0",
        when=strings == "view",
        error_type=pa.ArrowInvalid,
    ):
        result = pa.table(reader)
    assert result["x"].type == expected
    assert result.to_pydict() == {"x": ["abc"]}


def test_strict_union_order():
    store = SchemaStore.confluent()
    store.set(7, LONG.replace('"long"', '["long","null"]'))
    data = HEADER + b"\x00\x02"
    assert read_avro_stream(data, schema_store=store).read_all().num_rows == 1
    with pytest.raises(Exception, match="strict_mode"):
        read_avro_stream(data, schema_store=store, strict=True)


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 drops a final zero-byte datum",
)
def test_zero_width_datum():
    store = SchemaStore.confluent()
    store.set(7, LONG.replace('"long"', '"null"'))
    result = read_avro_stream(HEADER * 2, schema_store=store).read_all()
    schema = pa.schema(result.schema)
    assert schema.names == ["x"] and schema.types == [pa.null()]
    assert_avro_result(result.num_rows, 2, known_failure=1)


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 encodes fixed UUIDs as strings",
)
def test_fixed_uuid_encoding():
    schema = LONG.replace(
        '"long"', '{"type":"fixed","name":"Id","size":16,"logicalType":"uuid"}'
    )
    value = bytes(range(16))
    field = pa.field("x", pa.binary(16), metadata={"logicalType": "uuid"})
    table = pa.table({"x": [value]}, schema=pa.schema([field]))
    assert_avro_result(
        encode(table, schema),
        HEADER + value,
        known_failure=HEADER + b"\x4800010203-0405-0607-0809-0a0b0c0d0e0f",
    )
