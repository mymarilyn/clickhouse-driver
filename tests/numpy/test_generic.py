import types
from unittest import TestCase, skipIf
from unittest.mock import MagicMock

try:
    import numpy as np
    import pandas as pd
except ImportError:
    np = None
    pd = None

from tests.testcase import BaseTestCase
from tests.numpy.testcase import NumpyBaseTestCase


class GenericTestCase(NumpyBaseTestCase):
    n = 10

    def test_columnar(self):
        rv = self.client.execute(
            'SELECT number FROM numbers({})'.format(self.n), columnar=True
        )

        self.assertEqual(len(rv), 1)
        self.assertIsInstance(rv[0], (np.ndarray, ))

    def test_rowwise(self):
        rv = self.client.execute(
            'SELECT number FROM numbers({})'.format(self.n)
        )

        self.assertEqual(len(rv), self.n)
        self.assertIsInstance(rv[0], (np.ndarray, ))

    def test_insert_not_supported(self):
        data = [np.array(range(self.n))]

        with self.create_table('a Int32'):
            with self.assertRaises(ValueError) as e:
                self.client.execute(
                    'INSERT INTO test (a) VALUES', data
                )

            self.assertEqual(
                'NumPy inserts is only allowed with columnar=True',
                str(e.exception)
            )

    def test_with_column_types(self):
        rv = self.client.execute(
            'SELECT CAST(2 AS Int32) AS x', with_column_types=True
        )

        self.assertEqual(rv, ([(2, )], [('x', 'Int32')]))


class NumpyProgressTestCase(NumpyBaseTestCase):
    def test_select_with_progress(self):
        progress = self.client.execute_with_progress('SELECT 2')
        if self.server_version > (20,):
            # total_rows in progress depends on server version
            self.assertIn(
                list(progress), ([(1, 0), (1, 0)], [(1, 1), (1, 1)])
            )
        else:
            self.assertEqual(list(progress), [(1, 0)])
        self.assertEqual(progress.get_result(), [(2,)])
        self.assertTrue(self.client.connection.connected)

    def test_select_with_progress_no_progress_obtaining(self):
        progress = self.client.execute_with_progress('SELECT 2')
        self.assertEqual(progress.get_result(), [(2,)])


class NumpyIteratorTestCase(NumpyBaseTestCase):
    def test_select_with_iter(self):
        result = self.client.execute_iter(
            'SELECT number FROM system.numbers LIMIT 10'
        )
        self.assertIsInstance(result, types.GeneratorType)

        self.assertEqual(list(result), list(zip(range(10))))
        self.assertEqual(list(result), [])

    def test_select_with_iter_with_column_types(self):
        result = self.client.execute_iter(
            'SELECT CAST(number AS UInt32) as number '
            'FROM system.numbers LIMIT 10',
            with_column_types=True
        )
        self.assertIsInstance(result, types.GeneratorType)

        self.assertEqual(
            list(result),
            [[('number', 'UInt32')]] + list(zip(range(10)))
        )
        self.assertEqual(list(result), [])


@skipIf(pd is None, 'NumPy extras are not installed')
class DataFrameTimezoneTestCase(TestCase):
    def test_insert_aware_datetime(self):
        from pytz import timezone
        from clickhouse_driver import Client
        from clickhouse_driver.columns.numpy.datetimecolumn import (
            NumpyDateTime64Column
        )
        from clickhouse_driver.numpy.helpers import column_chunks

        tz = timezone('America/Chicago')
        # The repeated local hour represents two distinct instants.
        utc = pd.to_datetime([
            '2023-11-05 06:30:00.123456789', None,
            '2023-11-05 07:30:00.123456789'
        ], utc=True)
        df = pd.DataFrame({'ts': utc.tz_convert(tz)})
        client = MagicMock()
        context = client.connection.context
        context.client_settings = {'use_numpy': True}
        sample = client.receive_sample_block.return_value
        sample.columns_with_types = [
            ('ts', "Nullable(DateTime64(9, 'America/Chicago'))")
        ]
        Client.insert_dataframe(client, 'INSERT INTO test VALUES', df)

        data = client.send_data.call_args[0][1]
        column = NumpyDateTime64Column(context=context, timezone=tz, scale=9)
        actual = np.concatenate([
            column.apply_timezones_before_write(chunk[0])
            for chunk in column_chunks(data, 1)
        ])
        expected = utc.tz_localize(None).to_numpy('datetime64[ns]')
        np.testing.assert_array_equal(actual, expected)

    def test_nullable_datetime64_seconds_payload(self):
        from io import BytesIO
        from pytz import utc
        from clickhouse_driver.columns.numpy.datetimecolumn import (
            NumpyDateTime64Column
        )

        values = pd.to_datetime([None], utc=True).array
        column = NumpyDateTime64Column(context=MagicMock(), timezone=utc,
                                       scale=0)
        column.nullable = True
        buf = BytesIO()
        column.write_data(values, buf)

        # A NULL mask does not prevent overflow in toUnixTimestamp64Nano.
        self.assertEqual(buf.getvalue(), b'\x01' + bytes(8))
        self.assertTrue(pd.isna(values[0]))

    def test_non_nullable_aware_nat_uses_column_default(self):
        from io import BytesIO
        from pytz import timezone
        from clickhouse_driver.columns.numpy.datetimecolumn import (
            NumpyDateTimeColumn, NumpyDateTime64Column
        )

        values = pd.to_datetime([None], utc=True).array
        naive = np.array(['NaT'], dtype='datetime64[ns]')
        tz = timezone('America/Chicago')
        for default in (False, True):
            context = MagicMock()
            context.client_settings = {'input_format_null_as_default': default}
            for cls, kwargs in (
                (NumpyDateTimeColumn, {'timezone': tz}),
                (NumpyDateTime64Column, {'timezone': tz, 'scale': 0}),
                (NumpyDateTime64Column, {'local_timezone': tz, 'scale': 9})
            ):
                column = cls(context=context, **kwargs)
                actual, expected = BytesIO(), BytesIO()
                column.write_data(values, actual)
                column.write_data(naive, expected)
                self.assertEqual(actual.getvalue(), expected.getvalue())
                self.assertTrue(pd.isna(values[0]))


class DataFrameTestCase(NumpyBaseTestCase):
    def test_query_simple(self):
        df = self.client.query_dataframe(
            'SELECT CAST(number AS Int64) AS x FROM system.numbers LIMIT 100'
        )

        self.assertTrue(df.equals(pd.DataFrame({'x': range(100)})))

    def test_query_replace_whitespace_in_column_names(self):
        df = self.client.query_dataframe(
            'SELECT number AS "test me" FROM system.numbers LIMIT 100'
        )

        self.assertIn('test_me', df)

    def test_insert_simple(self):
        n = 10
        df = pd.DataFrame({
            'a': range(n),
            'b': [float(x) for x in range(n)]
        })

        with self.create_table('a Int64, b Float64'):
            rv = self.client.insert_dataframe('INSERT INTO test VALUES', df)
            self.assertEqual(rv, n)
            df2 = self.client.query_dataframe('SELECT * FROM test ORDER BY a')
            self.assertTrue(df.equals(df2))

    def test_insert_chunking(self):
        with self.create_table('a Int64'):
            rv = self.client.execute(
                'INSERT INTO test VALUES', [np.array(range(3))], columnar=True,
                settings={'insert_block_size': 1}
            )
            self.assertEqual(rv, 3)

    def test_insert_not_ordered_columns(self):
        n = 10
        df = pd.DataFrame({
            'b': range(n),
            'a': [str(x) for x in range(n)]
        })[['b', 'a']]

        with self.create_table('a String, b Float64'):
            rv = self.client.insert_dataframe(
                'INSERT INTO test (a, b) VALUES', df
            )
            self.assertEqual(rv, n)

    def test_empty_frame_shape(self):
        df = self.client.query_dataframe(
            'SELECT number AS a, number AS a FROM system.numbers LIMIT 0'
        )

        self.assertEqual(df.shape, (0, 2))

    def test_data_less_columns_than_expected(self):
        with self.create_table('a Int8, b Int8'):
            with self.assertRaises(ValueError) as e:
                df = pd.DataFrame([1, 2, 3], columns=['a'])
                self.client.insert_dataframe('INSERT INTO test VALUES', df)
            expected = "DataFrame missing required columns: ['b']"
            self.assertEqual(str(e.exception), expected)

    def test_data_different_columns_than_expected(self):
        with self.create_table('a Int8, b Int8'):
            with self.assertRaises(ValueError) as e:
                df = pd.DataFrame([[1, 2], [3, 4]], columns=['a', 'c'])
                self.client.insert_dataframe('INSERT INTO test VALUES', df)
            expected = "DataFrame missing required columns: ['b']"
            self.assertEqual(str(e.exception), expected)


class NoNumPyTestCase(BaseTestCase):
    def setUp(self):
        super(NoNumPyTestCase, self).setUp()

        try:
            import numpy  # noqa: F401
            import pandas  # noqa: F401
        except Exception:
            pass

        else:
            self.skipTest('NumPy extras are installed')

    def test_runtime_error_without_numpy(self):
        with self.assertRaises(RuntimeError) as e:
            with self.created_client(settings={'use_numpy': True}) as client:
                client.execute('SELECT 1')

        self.assertEqual(
            'Extras for NumPy must be installed', str(e.exception)
        )

    def test_query_dataframe(self):
        with self.assertRaises(RuntimeError) as e:
            with self.created_client(settings={'use_numpy': True}) as client:
                client.query_dataframe('SELECT 1 AS x')

        self.assertEqual(
            'Extras for NumPy must be installed', str(e.exception)
        )
