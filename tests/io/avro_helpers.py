import re


class KnownAvroFailure(AssertionError):
    """Only the exact result reproduced with arrow-avro can trigger an xfail."""


def assert_avro_result(actual, expected, *, known_failure):
    if actual == known_failure:
        raise KnownAvroFailure(f"Expected {expected!r}, got {actual!r}")
    assert actual == expected


def assert_truncated(finish, match):
    try:
        result = finish()
    except Exception as error:
        assert re.search(match, str(error)), str(error)
    else:
        if result is None or result.num_rows == 0:
            raise KnownAvroFailure("Truncated input was treated as clean EOF")
        raise AssertionError("Unexpected records after truncated input")
