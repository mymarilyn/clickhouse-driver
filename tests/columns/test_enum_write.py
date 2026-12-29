import enum
from io import BytesIO

import pytest

from clickhouse_driver.columns.service import get_column_by_spec
from clickhouse_driver.context import Context


def encode(spec, data):
    context = Context()
    context.client_settings = {'use_numpy': False}
    column = get_column_by_spec(spec, {'context': context})
    buf = BytesIO()
    column.write_data(data, buf)
    return buf.getvalue()


@pytest.mark.skipif(not hasattr(enum, 'StrEnum'), reason='Python 3.11+')
@pytest.mark.parametrize('width', [8, 16])
def test_strenum_in_array(width):
    class Kind(enum.StrEnum):
        FIRST = 'first'
        SECOND = 'second'

    spec = f"Array(Enum{width}('first' = -1, 'second' = 2))"
    assert encode(spec, [[Kind.FIRST, Kind.SECOND]]) == encode(
        spec, [['first', 'second']]
    )


def test_enum_name_lookup():
    class Kind(enum.Enum):
        first = 'other'

    assert encode("Enum8('first' = 1)", [Kind.first]) == b'\x01'


def test_string_enum_keeps_matching_name():
    class Kind(str, enum.Enum):
        FIRST = 'first'

    spec = "Enum8('FIRST' = 1, 'first' = 2)"
    assert encode(spec, [Kind.FIRST]) == b'\x01'
