from io import BytesIO
from struct import pack
from unittest import TestCase, skipIf

try:
    import numpy as np
    import pandas  # noqa: F401
except ImportError:
    np = None

from clickhouse_driver.columns.service import read_column
from clickhouse_driver.context import Context
from clickhouse_driver.varint import write_varint


@skipIf(np is None, 'NumPy extras are not installed')
class SparseTestCase(TestCase):
    END_OF_GRANULE_FLAG = 1 << 62

    def decode_column(self, data_type, n_rows, data, default_groups=()):
        # A native column payload makes the serialization deterministic.
        buf = BytesIO()
        if default_groups:
            write_varint(1, buf)  # Sparse serialization kind.
            for size in default_groups:
                write_varint(size, buf)
        buf.write(data)
        buf.seek(0)
        buf.read_one = lambda: ord(buf.read(1))

        context = Context()
        context.client_settings = {'use_numpy': True}
        return read_column(
            context, data_type, n_rows, buf,
            has_custom_serialization=bool(default_groups)
        )

    def assert_sparse_column(self, data_type, expected, groups, values):
        wire_dtype = expected.dtype.newbyteorder('<')
        dense = self.decode_column(data_type, len(expected),
                                   expected.astype(wire_dtype).tobytes())
        sparse = self.decode_column(data_type, len(expected), values, groups)
        self.assertIsInstance(sparse, np.ndarray)
        self.assertEqual(dense.dtype, wire_dtype)
        self.assertEqual(sparse.dtype, dense.dtype)
        np.testing.assert_array_equal(sparse, dense)
        np.testing.assert_array_equal(sparse, expected)

    def test_int32_with_defaults(self):
        expected = np.array([0, -5, 0, 7, 0, 0], dtype=np.int32)
        groups = [1, 1, self.END_OF_GRANULE_FLAG | 2]
        self.assert_sparse_column('Int32', expected, groups,
                                  pack('<ii', -5, 7))

    def test_float32_all_default(self):
        expected = np.zeros(4, dtype=np.float32)
        groups = [self.END_OF_GRANULE_FLAG | 4]
        self.assert_sparse_column('Float32', expected, groups, b'')

    def test_bool(self):
        expected = np.array([False, True, False])
        groups = [1, self.END_OF_GRANULE_FLAG | 1]
        self.assert_sparse_column('Bool', expected, groups, b'\x01')
