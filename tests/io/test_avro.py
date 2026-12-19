from io import BytesIO, StringIO
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pytest
from arro3.core import RecordBatchReader, Table
from arro3.io import read_avro, write_avro, write_avro_stream
from arro3.io.avro import fingerprint

from .avro_helpers import KnownAvroFailure, assert_avro_result, assert_truncated

EVENT = '{"type":"record","name":"Event","fields":[{"name":"x","type":"long"}]}'


def test_read_avro_reader_schema():
    # Independent OCF with one avro.schema entry, a 16-byte sync marker and
    # three zigzag-encoded longs (-1, 3, -64) in one uncompressed block.
    sync = bytes(range(16))
    header = b"Obj\x01\x02\x16avro.schema\x8c\x01" + EVENT.encode() + b"\x00" + sync
    data = header + b"\x06\x06\x01\x06\x7f" + sync
    source = bytearray(data)
    reader = read_avro(memoryview(source), batch_size=2)
    assert isinstance(reader, RecordBatchReader)
    assert [batch.num_rows for batch in reader] == [2, 1]
    source.clear()  # EOF releases the buffer even while the reader is alive.
    assert pa.table(read_avro(pa.py_buffer(data))).to_pydict() == {"x": [-1, 3, -64]}

    # Project out x and populate a new field from its default.
    schema = """{"type":"record","name":"Event","fields":[
        {"name":"label","type":"string","default":"new"}
    ]}"""
    result = pa.table(
        read_avro(data, reader_schema=schema, strings="view", strict=True)
    )
    assert result.to_pydict() == {"label": ["new"] * 3}
    assert result.field("label").type == pa.string_view()

    source = bytearray(data[:-1] + b"\xff")
    reader = read_avro(source)
    with pytest.raises(Exception, match="sync marker"):
        reader.read_next_batch()
    source.clear()


@pytest.mark.parametrize(
    ("compression", "codec"),
    [
        (None, b"null"),
        ("none", b"null"),
        ("deflate", b"deflate"),
        ("snappy", b"snappy"),
        ("zstd", b"zstandard"),
    ],
)
def test_write_avro_compression(compression, codec):
    table = pa.table({"x": [1, None, -3], "text": [None, "日本語", ""]})
    output = BytesIO()
    write_avro(table.to_reader(max_chunksize=2), output, compression=compression)
    assert output.getvalue().startswith(b"Obj\x01")
    assert b"avro.codec" + bytes([2 * len(codec)]) + codec in output.getvalue()
    output.seek(0)
    assert pa.table(read_avro(output)) == table


def test_write_avro_path_and_empty_table():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "out.avro"
        table = pa.table({"x": [10, 20]})
        write_avro(table.to_batches()[0], path)
        assert b"avro.codec\x0edeflate" in path.read_bytes()
        assert pa.table(read_avro(str(path))) == table
        write_avro(Table(table.slice(0, 0)), str(path))
        assert pa.table(read_avro(path)) == table.slice(0, 0)


def test_write_avro_embedded_schema():
    table = pa.table({"x": [1]}, metadata={"avro.schema": "{"})
    with pytest.raises(Exception, match="Invalid Avro schema JSON"):
        write_avro(table, BytesIO())

    table = pa.table({"x": [1, None]}, metadata={"avro.schema": EVENT})
    with pytest.raises(Exception, match="Required Avro field 'x' contains nulls"):
        write_avro(table, BytesIO())


def test_ocf_embedded_integer_type():
    field = pa.field("x", pa.int32(), nullable=False)
    schema = pa.schema([field], metadata={"avro.schema": EVENT})
    table = pa.table({"x": [0, 42]}, schema=schema)
    with pytest.raises(ValueError, match="Incompatible Avro field 'x'"):
        write_avro(table, BytesIO())

    output = BytesIO()
    int_schema = EVENT.replace('"long"', '"int"')
    write_avro(table.replace_schema_metadata({"avro.schema": int_schema}), output)
    assert pa.table(read_avro(output.getvalue())) == table


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 writes the embedded field order but derives the OCF header",
)
def test_write_avro_embedded_field_order():
    schema = """{"type":"record","name":"Event","fields":[
        {"name":"y","type":["null","long"]},
        {"name":"x","type":["null","long"]}
    ]}"""
    table = pa.table({"x": [1], "y": [2]}, metadata={"avro.schema": schema})
    output = BytesIO()
    write_avro(table, output)
    assert_avro_result(
        pa.table(read_avro(output.getvalue())),
        table,
        known_failure=pa.table({"x": [2], "y": [1]}),
    )


def test_write_avro_null_union_branch():
    schema = EVENT.replace('"long"', '["null","long","string"]')
    union = pa.UnionArray.from_dense(
        pa.array([4, 6, 8, 6], pa.int8()),
        pa.array([0, 0, 0, 1], pa.int32()),
        [pa.nulls(1), pa.array([1, None]), pa.array(["abc"])],
        type_codes=[4, 6, 8],
    )
    # A slice can leave an unreferenced null in a child array.
    table = pa.table({"x": union.slice(0, 3)})
    output = BytesIO()
    write_avro(table, output)
    assert pa.table(read_avro(output.getvalue())).to_pydict() == {"x": [None, 1, "abc"]}
    output = BytesIO()
    write_avro_stream(
        table,
        output,
        writer_schema=schema,
        fingerprint_strategy=fingerprint.confluent(7),
    )
    prefix = b"\x00\x00\x00\x00\x07"
    assert (
        output.getvalue()
        == prefix + b"\x00" + prefix + b"\x02\x02" + prefix + b"\x04\x06abc"
    )

    # Avro requires null values to select the null branch.
    with pytest.raises(Exception, match="null branch"):
        write_avro(pa.table({"x": union}), BytesIO())


def test_write_avro_empty_batches():
    batch = pa.record_batch({"x": [1]})
    empty = batch.slice(0, 0)
    reader = pa.RecordBatchReader.from_batches(batch.schema, [empty, batch, empty])
    output = BytesIO()
    write_avro(reader, output)
    assert pa.table(read_avro(output.getvalue())).to_pydict() == {"x": [1]}


@pytest.mark.parametrize(
    ("strategy", "prefix"),
    [
        # CRC-64-AVRO of the parsing canonical form of EVENT, little endian.
        (fingerprint.rabin(), bytes.fromhex("c3 01 98 c6 26 c7 3d 75 6d 45")),
        (fingerprint.confluent(0x01020304), bytes.fromhex("00 01 02 03 04")),
        (
            fingerprint.apicurio(0x0102030405060708),
            bytes.fromhex("00 01 02 03 04 05 06 07 08"),
        ),
    ],
)
def test_write_avro_stream_frames(strategy, prefix):
    # Nullable Arrow fields are valid for required Avro fields if all values are present.
    table = pa.table({"x": [-1, 64]})
    output = BytesIO()
    write_avro_stream(
        table.to_reader(max_chunksize=1),
        output,
        fingerprint_strategy=strategy,
        writer_schema=EVENT,
    )
    assert output.getvalue() == prefix + b"\x01" + prefix + b"\x80\x01"

    output = BytesIO()
    batch = table.replace_schema_metadata({"avro.schema": EVENT}).to_batches()[0]
    write_avro_stream(batch, output, fingerprint_strategy=strategy)
    assert output.getvalue() == prefix + b"\x01" + prefix + b"\x80\x01"


@pytest.mark.parametrize(
    "values, message",
    [
        (["text"], "Incompatible Avro field 'x'"),
        ([1, None], "Required Avro field 'x' contains nulls"),
    ],
)
def test_write_avro_stream_schema_mismatch(values, message):
    table = pa.table({"x": values})
    with pytest.raises(Exception, match=message):
        write_avro_stream(
            table.to_reader(max_chunksize=1),
            BytesIO(),
            fingerprint_strategy=fingerprint.confluent(7),
            writer_schema=EVENT,
        )


def test_avro_errors():
    table = pa.table({"x": [1]})
    with pytest.raises(ValueError, match="compression"):
        write_avro(table, BytesIO(), compression="brotli")
    with pytest.raises(ValueError, match="batch_size"):
        read_avro(b"", batch_size=0)
    with pytest.raises(ValueError, match="strings"):
        read_avro(b"", strings="unknown")
    with pytest.raises(Exception, match="(?i)header|magic"):
        read_avro(b"not avro")
    with pytest.raises(Exception, match="schema"):
        write_avro_stream(
            table,
            BytesIO(),
            fingerprint_strategy=fingerprint.rabin(),
            writer_schema="{",
        )


def test_avro_flush_error():
    class FailingSink(BytesIO):
        def flush(self):
            raise OSError("flush failed")

    with pytest.raises(Exception, match="flush failed"):
        write_avro(pa.table({"x": [1]}), FailingSink())


def test_invalid_write_count():
    class InvalidSink(BytesIO):
        def write(self, data):
            return len(data) + 1

    with pytest.raises(Exception, match="write.*more bytes"):
        write_avro(pa.table({"x": [1]}), InvalidSink())


@pytest.mark.parametrize("framed", [False, True])
def test_write_error_is_not_retried(framed):
    class FailingSink(BytesIO):
        attempts = 0

        def write(self, data):
            self.attempts += 1
            raise OSError("write failed")

    output = FailingSink()
    data = pa.table({"x": [1]})
    with pytest.raises(Exception, match="write failed"):
        if framed:
            write_avro_stream(data, output, fingerprint_strategy=fingerprint.rabin())
        else:
            write_avro(data, output)
    assert output.attempts == 1


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 ignores an incomplete final OCF block",
)
def test_truncated_ocf():
    output = BytesIO()
    table = pa.table({"x": [1, 2, 3]})
    write_avro(table, output)
    data = output.getvalue()
    assert pa.table(read_avro(data)) == table
    reader = read_avro(data[:-1])
    assert_truncated(lambda: next(reader, None), match="(?i)truncated|eof|incomplete")


def test_writer_field_names():
    for names in (["x", "x"], ["a b", "a_b"]):
        with pytest.raises(ValueError, match="field name"):
            write_avro(pa.Table.from_arrays([[1], [2]], names=names), BytesIO())

    with pytest.raises(ValueError, match="fields"):
        write_avro_stream(
            pa.table({"x": [1], "y": [2]}),
            BytesIO(),
            fingerprint_strategy=fingerprint.rabin(),
            writer_schema=EVENT,
        )


def test_nested_writer_types_match_by_name():
    schema = """{"type":"record","name":"Outer","fields":[
        {"name":"x","type":{"type":"record","name":"Inner","fields":[
            {"name":"b","type":["null","long"]},
            {"name":"a","type":["null","string"]}
        ]}}
    ]}"""
    with pytest.raises(ValueError, match="Avro field"):
        write_avro_stream(
            pa.table({"x": [{"a": 42, "b": "text"}]}),
            BytesIO(),
            fingerprint_strategy=fingerprint.confluent(7),
            writer_schema=schema,
        )


def test_untyped_ocf_field():
    with pytest.raises(ValueError, match="Null"):
        write_avro(pa.table({"x": [None]}), BytesIO())


def write_zero_width_ocf(table):
    output = BytesIO()
    write_avro(table, output, compression=None)
    data = output.getvalue()
    # Three records, zero payload bytes, between the two sync markers.
    assert data[-18:-16] == b"\x06\x00"
    assert data[-34:-18] == data[-16:]
    return data


def test_write_zero_field_ocf():
    data = write_zero_width_ocf(pa.table({"x": [1, 2, 3]}).select([]))
    assert b'"fields":[]' in data


@pytest.mark.parametrize(
    "name, record_type",
    [("x", "record"), ('"x"', '"record"'), (r'"\u0078"', r'"\u0072ecord"')],
)
def test_matching_record_metadata(name, record_type):
    field = pa.field("x", pa.int64(), nullable=False, metadata={"name": name})
    schema = pa.schema([field], metadata={"type": record_type})
    table = pa.table({"x": [42]}, schema=schema)
    output = BytesIO()
    write_avro(table, output)
    assert pa.table(read_avro(output.getvalue())).to_pydict() == {"x": [42]}
    output = BytesIO()
    write_avro_stream(table, output, fingerprint_strategy=fingerprint.confluent(7))
    assert output.getvalue() == b"\x00\x00\x00\x00\x07\x54"


def test_conflicting_record_names_and_types():
    with pytest.raises(ValueError, match="metadata"):
        write_avro(pa.table({"x": [1]}, metadata={"type": "array"}), BytesIO())
    for name, value in [("x", "other"), ("true", "true"), ("x", '\u00a0"x"')]:
        field = pa.field(name, pa.int64(), metadata={"name": value})
        with pytest.raises(ValueError, match="metadata"):
            write_avro(pa.table({name: [1]}, schema=pa.schema([field])), BytesIO())


@pytest.mark.parametrize("metadata", [{}, {"avro.schema": EVENT}])
def test_conflicting_metadata(metadata):
    field = pa.field("x", pa.int64(), metadata={"type": "long"})
    table = pa.table({"x": [1]}, schema=pa.schema([field], metadata=metadata))
    with pytest.raises(ValueError, match="metadata"):
        write_avro(table, BytesIO())

    with pytest.raises(ValueError, match="metadata"):
        write_avro(
            pa.table({"x": [1]}, metadata={**metadata, "fields": "[]"}), BytesIO()
        )


def test_nullable_string_view():
    buf = BytesIO()
    write_avro(pa.table({"s": ["foo", None, ""]}), buf)
    assert pa.table(read_avro(buf.getvalue(), strings="view")).to_pydict() == {
        "s": ["foo", None, ""]
    }


def test_binary_io_without_seek():
    class Output:
        def __init__(self):
            self.data = bytearray()

        def write(self, data):
            self.data.extend(data)
            return len(data)

        def flush(self):
            pass

    class Input:
        def __init__(self, data):
            self.read = BytesIO(data).read

    output = Output()
    table = pa.table({"x": [1, 2]})
    write_avro(table, output)
    assert pa.table(read_avro(Input(output.data))) == table


def test_text_input():
    source = StringIO("Obj\x01")
    with pytest.raises(TypeError, match="binary"):
        read_avro(source)
    assert source.tell() == 0


def test_text_sink():
    with pytest.raises(TypeError, match="binary"):
        write_avro_stream(
            pa.table({"x": [1]}),
            StringIO(),
            fingerprint_strategy=fingerprint.confluent(1),
        )


def test_list_item_metadata_is_not_a_record_field():
    item = pa.field("item", pa.int64(), metadata={"name": "tag"})
    table = pa.table({"x": pa.array([[1]], type=pa.list_(item))})
    output = BytesIO()
    write_avro(table, output)
    assert pa.table(read_avro(output.getvalue())).to_pydict() == table.to_pydict()


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 skips OCF blocks with zero data bytes",
)
def test_zero_width_ocf_block():
    schema = pa.schema([pa.field("x", pa.struct([]), nullable=False)])
    data = write_zero_width_ocf(pa.table({"x": [{}, {}, {}]}, schema=schema))
    reader = read_avro(data)
    assert pa.schema(reader.schema) == schema
    assert_avro_result(reader.read_all().num_rows, 3, known_failure=0)


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 misindexes sliced Boolean children",
)
def test_sliced_boolean_child():
    child = pa.array([False, True, False]).slice(1)
    table = pa.table({"x": pa.ListArray.from_arrays([0, 2], child)})
    output = BytesIO()
    write_avro(table, output)
    assert_avro_result(
        pa.table(read_avro(output.getvalue())),
        table,
        known_failure=pa.table({"x": [[True, True]]}),
    )
