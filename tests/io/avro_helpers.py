import re
from contextlib import contextmanager


class KnownAvroFailure(AssertionError):
    """Only the exact result reproduced with arrow-avro can trigger an xfail."""


@contextmanager
def known_avro_error(message, *, when=True, error_type=Exception):
    """Recognize a native failure only at the decoder call that produces it."""
    try:
        yield
    except Exception as error:
        if when and type(error) is error_type and str(error) == message:
            raise KnownAvroFailure(message) from error
        raise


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
        if result is None:
            raise KnownAvroFailure("Truncated input was treated as clean EOF")
        raise AssertionError("Unexpected batch after truncated input")
