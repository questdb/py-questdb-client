#!/usr/bin/env python3
"""Smoke tests for the Arrow PyCapsule Interface dispatch path
(`__arrow_c_stream__`) used by polars / pyarrow / generic Arrow-native
DataFrame inputs to `QuestDB.dataframe()`.
"""

import sys
sys.dont_write_bytecode = True
import datetime
import decimal
import os
import struct
import unittest
import uuid

import patch_path

PROJ_ROOT = patch_path.PROJ_ROOT
sys.path.append(str(PROJ_ROOT / 'c-questdb-client' / 'system_test'))

import questdb._client as qi
from qwp_ws_ack_server import QwpAckServer

try:
    import polars as pl
except ImportError:
    pl = None

try:
    import pyarrow as pa
except ImportError:
    pa = None

try:
    import pandas as pd
except ImportError:
    pd = None

# pyarrow-backed pandas frames take the Arrow path only from pandas 2.2,
# which adds `DataFrame.__arrow_c_stream__`.
PANDAS_HAS_ARROW_STREAM = (
    pd is not None and hasattr(pd.DataFrame, '__arrow_c_stream__'))


def _client_conf(port):
    return (
        f'ws::addr=127.0.0.1:{port};lazy_connect=true;'
        'sender_pool_min=1;'
        'sender_pool_max=1;'
        'pool_reap=manual;')


def _ts_us(year, month, day, hour=0, minute=0, second=0):
    return int(datetime.datetime(
        year, month, day, hour, minute, second,
        tzinfo=datetime.timezone.utc).timestamp() * 1_000_000)


# Physical layouts each pinned producer is expected to exercise. An explicit
# "not emitted" is intentional: absence must be reviewed rather than silently
# disappearing when a producer changes its export behavior.
ARROW_PRODUCER_LAYOUT_MATRIX = {
    'pyarrow': {
        'fixed-width': 'emitted',
        'variable-width': 'emitted',
        'view': 'emitted by pyarrow 25',
        'fixed-size-binary': 'emitted',
        'list/large-list/fixed-size-list': 'emitted',
        'dictionary': 'emitted',
        'decimal': 'emitted',
    },
    'pandas': {
        'fixed-width': 'emitted',
        'variable-width': 'emitted',
        'view': 'not emitted by the pinned pandas export',
        'fixed-size-binary': 'not emitted by standard pandas dtypes',
        'list/large-list/fixed-size-list': 'not emitted by stable pandas dtypes',
        'dictionary': 'emitted by Categorical',
        'decimal': 'not emitted by stable pandas dtypes',
    },
    'polars': {
        'fixed-width': 'emitted',
        'variable-width': 'emitted as Arrow view layouts',
        'view': 'emitted',
        'fixed-size-binary': 'not emitted; Polars Binary is variable-width',
        'list/large-list/fixed-size-list': 'List and fixed Array emitted; LargeList not emitted',
        'dictionary': 'not part of this pinned producer fixture',
        'decimal': 'not part of this pinned producer fixture',
    },
}


class TestArrowFfiProducerLayoutMatrix(unittest.TestCase):
    def _assert_writes(self, frame, name):
        with QwpAckServer(record_payloads=True) as server:
            with qi.QuestDB.from_conf(_client_conf(server.port)) as client:
                client.dataframe(
                    frame, table_name=name, at=qi.ServerTimestamp,
                    symbols=False)
            self.assertGreaterEqual(server.wait_binary_frames_settled(), 1)
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['accepted_connections'], 1)
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    def test_matrix_has_no_implicit_omissions(self):
        expected = {
            'fixed-width', 'variable-width', 'view', 'fixed-size-binary',
            'list/large-list/fixed-size-list', 'dictionary', 'decimal'}
        self.assertEqual(set(ARROW_PRODUCER_LAYOUT_MATRIX), {
            'pyarrow', 'pandas', 'polars'})
        for producer, layouts in ARROW_PRODUCER_LAYOUT_MATRIX.items():
            with self.subTest(producer=producer):
                self.assertEqual(set(layouts), expected)
                self.assertNotIn(None, layouts.values())

    def test_ci_producer_versions_match_declared_pins(self):
        pins = os.environ.get('TEST_QUESTDB_ARROW_PRODUCER_PINS')
        if not pins:
            self.skipTest('exact producer versions are asserted on the pinned CI leg')
        installed = {
            'pandas': pd.__version__,
            'pyarrow': pa.__version__,
            'polars': pl.__version__,
        }
        expected = dict(item.split('=', 1) for item in pins.split(','))
        self.assertEqual(installed, expected)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_emitted_layouts_pass_preflight(self):
        columns = {
            'i64': pa.array([1, 2], type=pa.int64()),
            'flag': pa.array([True, False], type=pa.bool_()),
            'stamp': pa.array([1, 2], type=pa.timestamp('us', tz='UTC')),
            'text': pa.array(['alpha', 'beta'], type=pa.string()),
            'large_text': pa.array(['alpha', 'beta'], type=pa.large_string()),
            'blob': pa.array([b'a', b'b'], type=pa.binary()),
            'fixed_blob': pa.array([b'abcd', b'efgh'], type=pa.binary(4)),
            'list': pa.array([[1.0], [2.0, 3.0]], type=pa.list_(pa.float64())),
            'large_list': pa.array(
                [[1.0], [2.0, 3.0]], type=pa.large_list(pa.float64())),
            'fixed_list': pa.array(
                [[1.0, 2.0], [3.0, 4.0]], type=pa.list_(pa.float64(), 2)),
            'category': pa.array(['a', 'b']).dictionary_encode(),
            'decimal': pa.array(
                [decimal.Decimal('1.25'), decimal.Decimal('2.50')],
                type=pa.decimal128(12, 2)),
        }
        if hasattr(pa, 'string_view'):
            columns['text_view'] = pa.array(['alpha', 'beta'], type=pa.string_view())
            columns['binary_view'] = pa.array([b'a', b'b'], type=pa.binary_view())
        self._assert_writes(pa.table(columns), 'arrow_layouts_pyarrow')

    @unittest.skipIf(pd is None or pa is None, 'pandas/pyarrow not installed')
    def test_pandas_categorical_dictionary_and_emitted_layouts_pass(self):
        frame = pd.DataFrame({
            'i64': pd.Series([1, 2], dtype='int64'),
            'text': pd.Series(['alpha', 'beta'], dtype='string[pyarrow]'),
            'category': pd.Categorical(['a', 'b']),
        })
        exported = pa.Table.from_pandas(frame, preserve_index=False)
        self.assertTrue(pa.types.is_dictionary(exported.schema.field('category').type))
        self._assert_writes(frame, 'arrow_layouts_pandas')

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_emitted_view_and_array_layouts_pass(self):
        frame = pl.DataFrame({
            'i64': pl.Series('i64', [1, 2], dtype=pl.Int64),
            'text': pl.Series('text', ['alpha', 'beta'], dtype=pl.String),
            'blob': pl.Series('blob', [b'a', b'b'], dtype=pl.Binary),
            'list': pl.Series(
                'list', [[1.0], [2.0, 3.0]], dtype=pl.List(pl.Float64)),
            'fixed_list': pl.Series(
                'fixed_list', [[1.0, 2.0], [3.0, 4.0]],
                dtype=pl.Array(pl.Float64, 2)),
        })
        self._assert_writes(frame, 'arrow_layouts_polars')


class TestCapsulePathPyArrow(unittest.TestCase):

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_table_designated_ts_column(self):
        schema = pa.schema([
            pa.field('symbol', pa.string()),
            pa.field('price', pa.float64()),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'symbol': ['ETH-USD', 'BTC-USD', 'ETH-USD'],
            'price':  [2615.54, 67234.12, 2620.88],
            'ts':     [_ts_us(2025, 1, 1, 12, 0, 0),
                       _ts_us(2025, 1, 1, 12, 0, 1),
                       _ts_us(2025, 1, 1, 12, 0, 2)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(table, table_name='trades', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['accepted_connections'], 1)
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_designated_ts_by_int_index(self):
        schema = pa.schema([
            pa.field('symbol', pa.string()),
            pa.field('price', pa.float64()),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'symbol': ['ETH-USD', 'BTC-USD'],
            'price':  [2615.54, 67234.12],
            'ts':     [_ts_us(2025, 1, 1, 12, 0, 0),
                       _ts_us(2025, 1, 1, 12, 0, 1)],
        }, schema=schema)
        for at in (2, -1):
            with QwpAckServer() as server:
                client = qi.QuestDB.from_conf(_client_conf(server.port))
                try:
                    client.dataframe(table, table_name='trades', at=at)
                finally:
                    client.close()
                stats = server.snapshot()
            self.assertEqual(stats['errors'], [])
            self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_at_int_index_out_of_range(self):
        schema = pa.schema([
            pa.field('v', pa.int64()),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'v':  [1],
            'ts': [_ts_us(2025, 1, 1)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(IndexError, 'index out of range'):
                    client.dataframe(table, table_name='oob', at=5)
            finally:
                client.close()

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_record_batch_via_table_from_batches(self):
        schema = pa.schema([
            pa.field('seq', pa.int64()),
            pa.field('ts', pa.timestamp('us')),
        ])
        batch = pa.RecordBatch.from_pydict({
            'seq': [1, 2],
            'ts':  [_ts_us(2025, 1, 1), _ts_us(2025, 1, 2)],
        }, schema=schema)
        table = pa.Table.from_batches([batch])
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(table, table_name='seq_log', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_max_rows_per_batch_splits(self):
        n = 64
        schema = pa.schema([
            pa.field('v', pa.int64()),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'v':  list(range(n)),
            'ts': [_ts_us(2025, 1, 1) + i for i in range(n)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    table,
                    table_name='split',
                    at='ts',
                    max_rows_per_batch=16)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 4)

    @unittest.skipIf(
        pa is None or pd is None
        or not hasattr(pd.DataFrame, '__arrow_c_stream__'),
        'needs pyarrow and pandas >= 2.2')
    def test_pandas_object_index_uses_whole_frame_arrow_schema(self):
        frame = pd.DataFrame(
            {'v': pd.array(range(6), dtype='int64[pyarrow]')},
            index=pd.Index(
                [decimal.Decimal('1')] * 3
                + [decimal.Decimal('1.123456')] * 3,
                name='k', dtype=object))

        # Each independently exported slice has a different decimal scale.
        self.assertNotEqual(
            pa.Table.from_pandas(frame.iloc[:3]).schema.field('k').type,
            pa.Table.from_pandas(frame.iloc[3:]).schema.field('k').type)
        expected = pa.Table.from_pandas(frame).schema.field('k').type
        self.assertEqual(expected.scale, 6)
        expected_table = pa.Table.from_pandas(frame)

        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                # The pandas input is split by the client. Compare its two
                # wire batches with slices of the explicitly typed whole-frame
                # Arrow table, which gives both batches the same decimal type.
                client.dataframe(
                    frame, table_name='decimal_index',
                    at=qi.ServerTimestamp, symbols=False,
                    max_rows_per_batch=3)
                for offset in (0, 3):
                    client.dataframe(
                        expected_table.slice(offset, 3),
                        table_name='decimal_index', at=qi.ServerTimestamp,
                        symbols=False)
            finally:
                client.close()
            self.assertGreaterEqual(server.wait_binary_frames_settled(), 4)
            stats = server.snapshot()

        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 4)
        # Each write also sends a small empty commit frame. Compare only the
        # row-bearing frames in the order sent.
        row_frames = [payload for payload in stats['binary_payloads']
                      if len(payload) > 14]
        self.assertEqual(len(row_frames), 4)
        # The sender alternates the two wire channels; ignore that routing
        # byte while comparing the encoded schema and values.
        normalize = lambda payload: payload[:5] + payload[6:]
        self.assertEqual(
            [normalize(payload) for payload in row_frames[:2]],
            [normalize(payload) for payload in row_frames[2:]])

    @unittest.skipIf(
        pa is None or pd is None
        or not hasattr(pd.DataFrame, '__arrow_c_stream__'),
        'needs pyarrow and pandas >= 2.2')
    def test_pandas_roundtrip_claim_survives_whole_frame_conversion(self):
        value = bytes(range(16))
        frame = pd.DataFrame({
            'u': pd.array(
                [value] * 6, dtype=pd.ArrowDtype(pa.binary(16))),
        })
        frame.attrs['questdb'] = {
            'version': 1, 'columns': {'u': {'kind': 'uuid'}}}

        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    frame, table_name='claimed_uuid',
                    at=qi.ServerTimestamp, symbols=False,
                    max_rows_per_batch=3)
            finally:
                client.close()
            self.assertGreaterEqual(server.wait_binary_frames_settled(), 2)
            stats = server.snapshot()

        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 2)

    @unittest.skipIf(
        pa is None or pd is None
        or not hasattr(pd.DataFrame, '__arrow_c_stream__'),
        'needs pyarrow and pandas >= 2.2')
    def test_pandas_positional_symbols_ignore_exported_index(self):
        frame = pd.DataFrame(
            {'sym': pd.array(['a', 'b', 'a'], dtype='string[pyarrow]')},
            index=pd.Index(['x', 'y', 'z'], name='k', dtype=object))

        def row_frames(source, symbols):
            with QwpAckServer(record_payloads=True) as server:
                client = qi.QuestDB.from_conf(_client_conf(server.port))
                try:
                    client.dataframe(
                        source, table_name='symbols_index',
                        at=qi.ServerTimestamp, symbols=symbols,
                        max_rows_per_batch=2)
                finally:
                    client.close()
                self.assertGreaterEqual(
                    server.wait_binary_frames_settled(), 2)
                stats = server.snapshot()
            self.assertEqual(stats['errors'], [])
            return [payload for payload in stats['binary_payloads']
                    if len(payload) > 14]

        actual = row_frames(frame, [-1])
        expected = row_frames(pa.Table.from_pandas(frame), ['sym'])
        self.assertEqual(len(actual), 2)
        self.assertEqual(len(expected), 2)
        normalize = lambda payload: payload[:5] + payload[6:]
        self.assertEqual(
            [normalize(payload) for payload in actual],
            [normalize(payload) for payload in expected])


    @unittest.skipIf(
        pa is None or pd is None
        or not hasattr(pd.DataFrame, '__arrow_c_stream__'),
        'needs pyarrow and pandas >= 2.2')
    def test_pandas_fixed_size_binary_claim_with_non_str_labels(self):
        # The claim must name the column the way pyarrow exports it. A
        # claimed UUID goes out in wire order; unclaimed pandas columns
        # are refused because the width alone does not establish a type.
        value = bytes(range(16))
        for label in ('u', 0, b'u'):
            df = pd.DataFrame({
                label: pd.Series(
                    pa.array([value], pa.binary(16)),
                    dtype=pd.ArrowDtype(pa.binary(16))),
                'ts': pd.Series(
                    pa.array([_ts_us(2025, 1, 1)], pa.timestamp('us')),
                    dtype=pd.ArrowDtype(pa.timestamp('us'))),
            })
            with self.subTest(label=label):
                with QwpAckServer(record_payloads=True) as server:
                    client = qi.QuestDB.from_conf(_client_conf(server.port))
                    try:
                        with self.assertRaises(qi.QuestDBError) as raised:
                            client.dataframe(df, table_name='u', at='ts')
                        self.assertEqual(
                            raised.exception.code,
                            qi.QuestDBErrorCode.BadDataFrame)
                        name = (label.decode('utf-8')
                                if isinstance(label, bytes) else str(label))
                        client.dataframe(
                            df, table_name='u', at='ts',
                            schema_overrides={name: 'uuid'})
                    finally:
                        client.close()
                    server.wait_binary_frames_settled()
                    stats = server.snapshot()
                self.assertEqual(stats['errors'], [])
                payload = b''.join(stats['binary_payloads'])
                self.assertIn(value[::-1], payload)
                self.assertNotIn(value, payload)

    @unittest.skipIf(
        pa is None or not hasattr(pa, 'string_view'),
        'needs pyarrow with string_view')
    def test_string_view_columns_follow_symbols(self):
        def ingest(col, symbols):
            with QwpAckServer(record_payloads=True) as server:
                client = qi.QuestDB.from_conf(_client_conf(server.port))
                try:
                    client.dataframe(
                        pa.table({'k': col, 'v': [1.0, 2.0, 3.0]}),
                        table_name='t',
                        at=qi.ServerTimestamp,
                        symbols=symbols)
                finally:
                    client.close()
                server.wait_binary_frames_settled()
                stats = server.snapshot()
            self.assertEqual(stats['errors'], [])
            return b''.join(stats['binary_payloads'])

        codes = pa.array([0, 1, 0], pa.int32())
        cols = {
            'plain': (pa.array(['a', 'b', 'a'], pa.string()),
                      pa.array(['a', 'b', 'a'], pa.string_view())),
            'dictionary': (
                pa.DictionaryArray.from_arrays(
                    codes, pa.array(['a', 'b'], pa.string())),
                pa.DictionaryArray.from_arrays(
                    codes, pa.array(['a', 'b'], pa.string_view()))),
        }
        for shape, (utf8, view) in cols.items():
            for symbols in (['k'], True, False):
                with self.subTest(shape=shape, symbols=symbols):
                    self.assertEqual(
                        ingest(view, symbols), ingest(utf8, symbols))


class TestCapsulePathPolars(unittest.TestCase):

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_dataframe_designated_ts(self):
        df = pl.DataFrame({
            'symbol': ['ETH-USD', 'BTC-USD'],
            'price':  [2615.54, 67234.12],
            'ts': [
                datetime.datetime(2025, 1, 1, 12, 0, 0),
                datetime.datetime(2025, 1, 1, 12, 0, 1),
            ],
        }, schema={
            'symbol': pl.Utf8,
            'price':  pl.Float64,
            'ts':     pl.Datetime('us'),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(df, table_name='trades', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_lazyframe_is_collected(self):
        lf = pl.LazyFrame({
            'v':  [1, 2, 3],
            'ts': [
                datetime.datetime(2025, 1, 1),
                datetime.datetime(2025, 1, 2),
                datetime.datetime(2025, 1, 3),
            ],
        }, schema={'v': pl.Int64, 'ts': pl.Datetime('us')})
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(lf, table_name='lazy_t', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_object_column_rejected(self):
        """polars exports ``Object`` as ``fixed_size_binary(8)`` of
        in-process handles. Without a check those addresses would land
        on the server as BINARY, so the column is rejected up front and
        nothing reaches the wire."""
        class Opaque:
            pass

        df = pl.DataFrame({
            'o': pl.Series('o', [Opaque(), Opaque()], dtype=pl.Object),
            'ts': [
                datetime.datetime(2025, 1, 1),
                datetime.datetime(2025, 1, 2),
            ],
        })
        self.assertEqual(df.schema['o'], pl.Object)
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError, 'polars Object dtype') as raised:
                    client.dataframe(df, table_name='obj_t', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(
            raised.exception.code,
            qi.QuestDBErrorCode.ArrowUnsupportedColumnKind)
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['binary_payloads'], [])

    # A polars `Object` column leaves polars as `fixed_size_binary(8)` of
    # in-process handles with nothing else marking it, and polars infers
    # `Object` for a list of `uuid.UUID` values. Each shape below carries
    # that column past the polars type check, so each is refused by its
    # width instead, with the code 5.0 refused all of them with. Nothing
    # may reach the server.

    def _assert_object_handles_refused(self, frame, message):
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError, message) as raised:
                    client.dataframe(
                        frame, table_name='obj_t', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(
            raised.exception.code,
            qi.QuestDBErrorCode.ArrowUnsupportedColumnKind)
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['binary_payloads'], [])

    def _uuid_object_frame(self):
        frame = pl.DataFrame({'id': [uuid.uuid4(), uuid.uuid4()]})
        self.assertEqual(frame.schema['id'], pl.Object)
        return frame

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_object_series_rejected(self):
        series = self._uuid_object_frame()['id']
        self._assert_object_handles_refused(series, 'polars Object dtype')

    @unittest.skipIf(pl is None or pa is None, 'polars/pyarrow not installed')
    def test_polars_object_column_exported_to_pyarrow_rejected(self):
        table = self._uuid_object_frame().to_arrow()
        self.assertEqual(table.schema.field('id').type, pa.binary(8))
        self._assert_object_handles_refused(
            table, "Bad column 'id': its values are 8 bytes each")

    @unittest.skipIf(
        pl is None or pa is None
        or not hasattr(pa.RecordBatchReader, 'from_stream'),
        'needs polars and pyarrow 15+ (RecordBatchReader.from_stream)')
    def test_polars_object_column_through_record_batch_reader_rejected(self):
        reader = pa.RecordBatchReader.from_stream(self._uuid_object_frame())
        self._assert_object_handles_refused(
            reader, "Bad column 'id': its values are 8 bytes each")

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_object_column_through_stream_wrapper_rejected(self):
        """A third-party frame type that hands out a polars frame's
        Arrow stream, as a dataframe-agnostic wrapper does."""
        class Wrapper:
            def __init__(self, inner):
                self._inner = inner

            def __arrow_c_stream__(self, requested_schema=None):
                return self._inner.__arrow_c_stream__(requested_schema)

        self._assert_object_handles_refused(
            Wrapper(self._uuid_object_frame()),
            "Bad column 'id': its values are 8 bytes each")

    @unittest.skipIf(
        pl is None or pa is None or pd is None,
        'polars/pyarrow/pandas not installed')
    def test_polars_object_column_in_arrow_backed_pandas_rejected(self):
        frame = self._uuid_object_frame().to_arrow().to_pandas(
            types_mapper=pd.ArrowDtype)
        self.assertEqual(frame['id'].dtype, pd.ArrowDtype(pa.binary(8)))
        self._assert_object_handles_refused(
            frame, "Bad column 'id': its values are 8 bytes each")


class TestQueryResultSource(unittest.TestCase):

    def test_failing_query_result_stream_raises(self):
        """A ``QueryResult`` whose stream fails is released while the
        ingest error is pending. The release must keep that error, and
        must not leave the cursor lock held. A dead cursor fails in
        ``get_schema``, so no server is needed for the source."""
        import threading
        result = qi.QueryResult(qi._CursorHandle())
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError, 'get_schema failed: cursor is closed'):
                    client.dataframe(result, table_name='t', at='ts')
            finally:
                client.close()
        closer = threading.Thread(target=result.close, daemon=True)
        closer.start()
        closer.join(10)
        self.assertFalse(closer.is_alive(), 'close() blocked on the lock')

    def test_failing_get_schema_zeroes_out(self):
        """A failing ``get_schema`` leaves ``out`` zeroed. duckdb before
        1.5 reads ``out`` even when ``get_schema`` fails, and crashed on
        an uninitialised struct."""
        import ctypes
        if not hasattr(ctypes, 'pythonapi'):
            self.skipTest('ctypes.pythonapi is CPython-only (PyPy lacks it)')

        class ArrowSchema(ctypes.Structure):
            _fields_ = [
                ('format', ctypes.c_void_p), ('name', ctypes.c_void_p),
                ('metadata', ctypes.c_void_p), ('flags', ctypes.c_int64),
                ('n_children', ctypes.c_int64),
                ('children', ctypes.c_void_p),
                ('dictionary', ctypes.c_void_p),
                ('release', ctypes.c_void_p),
                ('private_data', ctypes.c_void_p)]

        capsule = qi.QueryResult(qi._CursorHandle()).__arrow_c_stream__()
        get_pointer = ctypes.pythonapi.PyCapsule_GetPointer
        get_pointer.restype = ctypes.c_void_p
        get_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
        stream = get_pointer(capsule, b'arrow_array_stream')
        # `get_schema` is the first field of `ArrowArrayStream`.
        get_schema = ctypes.CFUNCTYPE(
            ctypes.c_int, ctypes.c_void_p,
            ctypes.POINTER(ArrowSchema)).from_address(stream)
        out = ArrowSchema()
        ctypes.memset(ctypes.byref(out), 0xAB, ctypes.sizeof(out))
        self.assertNotEqual(get_schema(stream, ctypes.byref(out)), 0)
        self.assertEqual(bytes(out), bytes(ctypes.sizeof(out)))

    def test_duckdb_reads_failing_stream(self):
        """A failing stream makes duckdb raise. duckdb before 1.5 read
        ``out`` of a failed ``get_schema`` and crashed the process.
        duckdb 1.5 reads the schema through ``__arrow_c_schema__`` and
        raises the stream's own error."""
        try:
            import duckdb
        except ImportError:
            self.skipTest('duckdb not installed')
        with self.assertRaises(Exception) as cm:
            duckdb.from_arrow(qi.QueryResult(qi._CursorHandle())).fetchall()
        version = tuple(int(p) for p in duckdb.__version__.split('.')[:2])
        if version >= (1, 5):
            self.assertIn('cursor is closed', str(cm.exception))


class TestServerTimestampAt(unittest.TestCase):
    """`at=ServerTimestamp` on the Arrow batch route: the frame carries no
    designated timestamp column and the server stamps each row on arrival
    (`flush_arrow_batch_at_now`). An explicit opt-in mirroring the row API."""

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_server_timestamp(self):
        df = pl.DataFrame({
            'symbol': ['ETH-USD', 'BTC-USD'],
            'price':  [2615.54, 67234.12],
        }, schema={'symbol': pl.Utf8, 'price': pl.Float64})
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='trades', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_server_timestamp(self):
        table = pa.table({
            'symbol': ['ETH-USD', 'BTC-USD'],
            'price':  [2615.54, 67234.12],
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    table, table_name='trades', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_ts_column_stays_field_with_server_timestamp(self):
        # A timestamp column in the frame is an ordinary field when the
        # caller opts into server stamping; it must not be promoted to
        # the designated timestamp.
        df = pl.DataFrame({
            'v': [1, 2],
            'ts': [
                datetime.datetime(2025, 1, 1),
                datetime.datetime(2025, 1, 2),
            ],
        }, schema={'v': pl.Int64, 'ts': pl.Datetime('us')})
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='t', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_empty_frame_server_timestamp_is_noop(self):
        df = pl.DataFrame({
            'symbol': pl.Series([], dtype=pl.Utf8),
            'price': pl.Series([], dtype=pl.Float64),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='t', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['binary_frames'], 0)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_numpy_pandas_server_timestamp(self):
        # NumPy-backed pandas routes through the chunk planner, whose
        # encoder supports server stamping via the chunk at_now opt-in.
        import pandas as pd
        df = pd.DataFrame({'sym': ['a', 'b'], 'x': [1, 2]})
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='t', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_numpy_pandas_server_timestamp_multi_chunk(self):
        # Server stamping must survive the max_rows_per_batch split: every
        # chunk carries the at_now opt-in, none carries a ts column.
        import pandas as pd
        n = 64
        df = pd.DataFrame({'sym': ['s'] * n, 'x': list(range(n))})
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='t', at=qi.ServerTimestamp,
                    max_rows_per_batch=16)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 4)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_arrow_backed_pandas_server_timestamp(self):
        import pandas as pd
        df = pd.DataFrame({'sym': ['a', 'b'], 'x': [1, 2]}).convert_dtypes(
            dtype_backend='pyarrow')
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='t', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_none_at_rejected_and_mentions_sentinel(self):
        df = pl.DataFrame({'v': [1]}, schema={'v': pl.Int64})
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError,
                        r'`ServerTimestamp` sentinel') as raised:
                    client.dataframe(df, table_name='t', at=None)
                self.assertEqual(
                    raised.exception.code,
                    qi.QuestDBErrorCode.InvalidTimestamp)
            finally:
                client.close()


class TestScalarAt(unittest.TestCase):
    """`at=TimestampNanos(...)` / `at=datetime(...)`: one fixed designated
    timestamp shared by every row, encoded as a repeated constant on both
    the Arrow batch route and the numpy chunk route."""

    AT_NANOS = 1_700_000_000_123_456_789

    def _ingest(self, df, at, **kw):
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(df, table_name='t', at=at, **kw)
            finally:
                client.close()
            return server.snapshot()

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_scalar_at(self):
        for at in (qi.TimestampNanos(self.AT_NANOS),
                   datetime.datetime(2024, 1, 1,
                                     tzinfo=datetime.timezone.utc)):
            stats = self._ingest(
                pl.DataFrame({'v': [1, 2]}, schema={'v': pl.Int64}), at)
            self.assertEqual(stats['errors'], [])
            self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyarrow_scalar_at(self):
        stats = self._ingest(
            pa.table({'v': [1, 2]}), qi.TimestampNanos(self.AT_NANOS))
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_numpy_pandas_scalar_at(self):
        import pandas as pd
        for at in (qi.TimestampNanos(self.AT_NANOS),
                   datetime.datetime(2024, 1, 1,
                                     tzinfo=datetime.timezone.utc)):
            stats = self._ingest(pd.DataFrame({'v': [1, 2]}), at)
            self.assertEqual(stats['errors'], [])
            self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_numpy_pandas_scalar_at_multi_chunk(self):
        import pandas as pd
        stats = self._ingest(
            pd.DataFrame({'v': list(range(64))}),
            qi.TimestampNanos(self.AT_NANOS), max_rows_per_batch=16)
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 4)

    def _ingest_recorded(self, df, at):
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(df, table_name='t', at=at)
            finally:
                client.close()
            server.wait_binary_frames_settled()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        return b''.join(stats['binary_payloads'])

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_scalar_at_nanos_on_wire(self):
        # The sentinel's little-endian int64 nanos must land in the frame
        # bytes when `at` is a fixed timestamp, and must be absent when
        # the server assigns each row's timestamp. Covers the Arrow batch
        # route (pyarrow table) and the numpy chunk route (pandas frame).
        import pandas as pd
        sentinel = struct.pack('<q', self.AT_NANOS)
        for df in (pa.table({'v': [1, 2]}),
                   pd.DataFrame({'v': [1, 2]})):
            scalar_bytes = self._ingest_recorded(
                df, qi.TimestampNanos(self.AT_NANOS))
            server_bytes = self._ingest_recorded(df, qi.ServerTimestamp)
            self.assertIn(sentinel, scalar_bytes)
            self.assertNotIn(sentinel, server_bytes)

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_tz_aware_datetime_object_column_on_wire(self):
        cells = [
            datetime.datetime(
                2021, 1, 1, 12, 0, 0, 123456, tzinfo=datetime.timezone.utc),
            datetime.datetime(
                1960, 6, 1, 7, 30, 0, 1,
                tzinfo=datetime.timezone(datetime.timedelta(hours=-5))),
            pd.Timestamp('2021-03-04T05:06:07.890123', tz='UTC'),
        ]
        utc = [c.astimezone(datetime.timezone.utc).replace(tzinfo=None)
               for c in cells]
        obj_df = pd.DataFrame({'ts': pd.Series(cells, dtype=object)})
        np_df = pd.DataFrame({'ts': pd.Series(utc).astype('datetime64[us]')})
        self.assertEqual(
            self._ingest_recorded(obj_df, qi.ServerTimestamp),
            self._ingest_recorded(np_df, qi.ServerTimestamp))

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_pre_epoch_datetime_rejected(self):
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        ValueError, 'before the Unix epoch'):
                    client.dataframe(
                        pl.DataFrame({'v': [1]}, schema={'v': pl.Int64}),
                        table_name='t',
                        at=datetime.datetime(
                            1969, 1, 1, tzinfo=datetime.timezone.utc))
            finally:
                client.close()
            self.assertEqual(server.snapshot()['binary_frames'], 0)

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_empty_frame_scalar_at_is_noop(self):
        stats = self._ingest(
            pl.DataFrame({'v': pl.Series([], dtype=pl.Int64)}),
            qi.TimestampNanos(self.AT_NANOS))
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['binary_frames'], 0)


@unittest.skipIf(pd is None or pa is None, 'pandas/pyarrow not installed')
class TestNdarrayArrayColumns(unittest.TestCase):
    """Object-dtype columns of float64 numpy-array cells land as QuestDB
    ARRAY(DOUBLE) through the columnar manual-planner route (promoted to
    Arrow list<double> and shipped via the Rust Arrow importer)."""

    def _ingest(self, df, **kw):
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(df, table_name='t', at='ts', **kw)
            finally:
                client.close()
            return server.snapshot()

    @staticmethod
    def _df(cells):
        import numpy as np
        import pandas as pd
        return pd.DataFrame({
            'ts': pd.date_range('2024-01-01', periods=len(cells), freq='s'),
            'vec': pd.Series(cells, dtype=object),
        })

    def test_1d_uniform_ragged_empty_noncontiguous(self):
        import numpy as np
        cells = [
            np.array([1.5, 2.5, 3.5]),
            np.array([4.5]),
            np.array([], dtype=np.float64),
            np.arange(10.0)[::2],
        ]
        stats = self._ingest(self._df(cells))
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    def test_2d_cells(self):
        import numpy as np
        stats = self._ingest(
            self._df([np.ones((2, 3)), np.zeros((3, 2))]))
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    def test_none_cell_is_null_row(self):
        import numpy as np
        stats = self._ingest(self._df([np.array([1.0]), None]))
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    def test_multi_chunk_split(self):
        import numpy as np
        cells = [np.array([float(i)]) for i in range(64)]
        stats = self._ingest(self._df(cells), max_rows_per_batch=16)
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 4)

    def test_mixed_cell_types_rejected(self):
        import numpy as np
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError, 'mixed object cells'):
                    client.dataframe(
                        self._df([np.array([1.0]), 'oops']),
                        table_name='t', at='ts')
            finally:
                client.close()
            self.assertEqual(server.snapshot()['binary_frames'], 0)


@unittest.skipUnless(
    os.environ.get('QDB_HTTP_ADDR'),
    'set QDB_HTTP_ADDR=host:port for a running QuestDB')
class TestServerInfoLive(unittest.TestCase):

    def test_server_info_snapshot(self):
        import time
        addr = os.environ['QDB_HTTP_ADDR']
        with qi.QuestDB.from_conf(f'ws::addr={addr};lazy_connect=true;') as client:
            info = client.server_info()
            self.assertIsInstance(info, qi.ServerInfo)
            self.assertIsInstance(info.role, qi.ServerRole)
            self.assertEqual(info.role_byte, info.role.c_value if
                             info.role is not qi.ServerRole.Other
                             else info.role_byte)
            self.assertGreaterEqual(info.epoch, 0)
            self.assertIsInstance(info.cluster_id, str)
            self.assertIsInstance(info.node_id, str)
            # Handshake wall-clock within 5 minutes of local clock.
            self.assertLess(
                abs(time.time_ns() - info.server_wall_ns), 300 * 10**9)
            # zone_id is None unless the server advertises CAP_ZONE.
            self.assertTrue(info.zone_id is None
                            or isinstance(info.zone_id, str))
            # Second snapshot reuses the pooled connection.
            info2 = client.server_info()
            self.assertEqual(info2.cluster_id, info.cluster_id)


class TestConnectionEvents(unittest.TestCase):
    """Connection lifecycle narration: `connection_listener` receives
    ConnectionEvents on a dedicated dispatcher thread."""

    @staticmethod
    def _collect():
        import threading
        events = []
        lock = threading.Lock()

        def listener(event):
            with lock:
                events.append(event)
        return events, listener

    @staticmethod
    def _wait_for(events, kinds, timeout=5.0):
        import time
        deadline = time.time() + timeout
        while time.time() < deadline:
            seen = {e.kind for e in events}
            if all(k in seen for k in kinds):
                return True
            time.sleep(0.01)
        return False

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_connected_fires_with_endpoint_and_counters(self):
        events, listener = self._collect()
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(
                _client_conf(server.port), connection_listener=listener)
            try:
                client.dataframe(
                    pl.DataFrame({'v': [1]}, schema={'v': pl.Int64}),
                    table_name='t', at=qi.ServerTimestamp)
                self.assertTrue(
                    self._wait_for(
                        events, [qi.ConnectionEventKind.Connected]),
                    [e.kind for e in events])
                connected = [
                    e for e in events
                    if e.kind is qi.ConnectionEventKind.Connected][0]
                self.assertEqual(connected.host, '127.0.0.1')
                self.assertEqual(connected.port, str(server.port))
                self.assertIsNone(connected.cause_code)
                self.assertGreater(connected.timestamp_millis, 0)
                self.assertGreaterEqual(
                    client.connection_events_delivered, 1)
                self.assertEqual(client.connection_events_dropped, 0)
            finally:
                client.close()

    @unittest.skipIf(pd is None, 'pandas not installed')
    def test_unreachable_fires_attempt_failed_and_unreachable(self):
        import socket
        events, listener = self._collect()
        blk = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        blk.bind(('127.0.0.1', 0))
        port = blk.getsockname()[1]
        blk.close()
        client = qi.QuestDB.from_conf(
            f'ws::addr=127.0.0.1:{port};lazy_connect=true;connect_timeout=100;'
            f'reconnect_max_duration_millis=200;sender_pool_min=1;sender_pool_max=1;',
            connection_listener=listener)
        try:
            import pandas as pd
            with self.assertRaises(qi.QuestDBError):
                # Reader-pool paths (e.g. server_info/query) are not yet
                # instrumented; ingest exercises the instrumented ingress
                # pool walk.
                client.dataframe(
                    pd.DataFrame({'v': [1]}), table_name='t',
                    at=qi.ServerTimestamp)
            self.assertTrue(
                self._wait_for(events, [
                    qi.ConnectionEventKind.EndpointAttemptFailed,
                    qi.ConnectionEventKind.AllEndpointsUnreachable]),
                [e.kind for e in events])
            attempt = [
                e for e in events
                if e.kind is qi.ConnectionEventKind.EndpointAttemptFailed][0]
            self.assertEqual(attempt.host, '127.0.0.1')
            self.assertIsNotNone(attempt.attempt_number)
            self.assertIsNotNone(attempt.cause_code)
        finally:
            client.close()

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_failover_fires_failed_over_with_previous_endpoint(self):
        import time
        events, listener = self._collect()
        server_a = QwpAckServer()
        server_a.start()
        server_b = QwpAckServer()
        server_b.start()
        try:
            client = qi.QuestDB.from_conf(
                f'ws::addr=127.0.0.1:{server_a.port},'
                f'127.0.0.1:{server_b.port};'
                f'lazy_connect=true;connect_timeout=200;sender_pool_min=1;sender_pool_max=1;'
                f'pool_reap=manual;',
                connection_listener=listener)
            try:
                df = pl.DataFrame({'v': [1]}, schema={'v': pl.Int64})
                client.dataframe(
                    df, table_name='t', at=qi.ServerTimestamp)
                self.assertTrue(self._wait_for(
                    events, [qi.ConnectionEventKind.Connected]))
                first_port = [
                    e for e in events
                    if e.kind is qi.ConnectionEventKind.Connected][0].port
                if first_port == str(server_a.port):
                    server_a.stop()
                else:
                    server_b.stop()
                deadline = time.time() + 5
                while time.time() < deadline and not any(
                        e.kind is qi.ConnectionEventKind.FailedOver
                        for e in events):
                    try:
                        client.dataframe(
                            df, table_name='t', at=qi.ServerTimestamp)
                    except qi.QuestDBError:
                        pass
                    time.sleep(0.05)
                failed_over = [
                    e for e in events
                    if e.kind is qi.ConnectionEventKind.FailedOver]
                self.assertTrue(
                    failed_over, [e.kind for e in events])
                self.assertEqual(
                    failed_over[0].previous_port, first_port)
            finally:
                client.close()
        finally:
            server_a.stop()
            server_b.stop()

    def test_listener_must_be_callable(self):
        with self.assertRaisesRegex(TypeError, 'must be callable'):
            qi.QuestDB.from_conf(
                'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                connection_listener='not-callable')

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_listener_exception_is_swallowed(self):
        def bad_listener(event):
            raise RuntimeError('listener bug')
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(
                _client_conf(server.port), connection_listener=bad_listener)
            try:
                client.dataframe(
                    pl.DataFrame({'v': [1]}, schema={'v': pl.Int64}),
                    table_name='t', at=qi.ServerTimestamp)
                import time
                deadline = time.time() + 5
                while (time.time() < deadline
                        and client.connection_events_delivered < 1):
                    time.sleep(0.01)
                self.assertGreaterEqual(
                    client.connection_events_delivered, 1)
            finally:
                client.close()


class TestSenderConnectionEvents(unittest.TestCase):
    """Sender-level connection narration: `connection_listener` on
    Sender.from_conf, mirroring Java's builder.connectionListener."""

    def test_establish_fires_connected_and_counters(self):
        import time
        events = []
        with QwpAckServer() as server:
            with qi.Sender.from_conf(
                    f'ws::addr=127.0.0.1:{server.port};lazy_connect=true;',
                    connection_listener=events.append) as sender:
                deadline = time.time() + 5
                while time.time() < deadline and (
                        not events
                        or sender.connection_events_delivered < 1):
                    time.sleep(0.01)
                self.assertTrue(events)
                self.assertIs(events[0].kind,
                              qi.ConnectionEventKind.Connected)
                self.assertEqual(events[0].host, '127.0.0.1')
                self.assertEqual(events[0].port, str(server.port))
                self.assertGreaterEqual(
                    sender.connection_events_delivered, 1)
                self.assertEqual(sender.connection_events_dropped, 0)

    def test_unreachable_establish_fires_failure_events(self):
        import socket
        import time
        blk = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        blk.bind(('127.0.0.1', 0))
        port = blk.getsockname()[1]
        blk.close()
        events = []
        sender = qi.Sender.from_conf(
            f'ws::addr=127.0.0.1:{port};lazy_connect=true;connect_timeout=100;'
            f'reconnect_max_duration_millis=200;',
            connection_listener=events.append)
        with self.assertRaises(qi.QuestDBError):
            sender.establish()
        deadline = time.time() + 5
        while time.time() < deadline and not any(
                e.kind is qi.ConnectionEventKind.AllEndpointsUnreachable
                for e in events):
            time.sleep(0.01)
        kinds = {e.kind for e in events}
        self.assertIn(qi.ConnectionEventKind.EndpointAttemptFailed, kinds)
        self.assertIn(qi.ConnectionEventKind.AllEndpointsUnreachable, kinds)
        attempt = [e for e in events if e.kind is
                   qi.ConnectionEventKind.EndpointAttemptFailed][0]
        self.assertIsNotNone(attempt.attempt_number)
        self.assertIsNotNone(attempt.cause_code)

    def test_non_ws_sender_listener_rejected(self):
        with self.assertRaisesRegex(
                qi.QuestDBError, 'only supported for QWP/WebSocket'):
            qi.Sender.from_conf(
                'http::addr=127.0.0.1:9000;',
                connection_listener=lambda event: None)

    def test_non_callable_listener_rejected(self):
        with self.assertRaisesRegex(TypeError, 'must be callable'):
            qi.Sender.from_conf(
                'ws::addr=127.0.0.1:9000;lazy_connect=true;',
                connection_listener='nope')


class TestSchemaOverrides(unittest.TestCase):

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_schema_overrides_ipv4_no_pyarrow(self):
        if qi._debug_dataframe_pyarrow_loaded():
            self.skipTest(
                'an earlier test already lazy-loaded pyarrow inside this '
                'process; the no-pyarrow assertion only holds when this '
                'test runs first.')
        df = pl.DataFrame({
            'addr': pl.Series('addr', [0x0A000001, 0xC0A80101],
                              dtype=pl.UInt32),
            'ts':   pl.Series('ts', [
                datetime.datetime(2025, 1, 1, tzinfo=datetime.timezone.utc),
                datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc),
            ], dtype=pl.Datetime('us', time_zone='UTC')),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df,
                    table_name='polars_ipv4',
                    at='ts',
                    schema_overrides={'addr': 'ipv4'})
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertFalse(
            qi._debug_dataframe_pyarrow_loaded(),
            'polars + schema_overrides path must not lazy-import pyarrow')

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_schema_overrides_symbol_no_pyarrow(self):
        if qi._debug_dataframe_pyarrow_loaded():
            self.skipTest(
                'an earlier test already lazy-loaded pyarrow inside this '
                'process; the no-pyarrow assertion only holds when this '
                'test runs first.')
        df = pl.DataFrame({
            'region': pl.Series('region', ['us-east', 'us-west', 'us-east']),
            'price':  pl.Series('price', [1.0, 2.0, 3.0], dtype=pl.Float64),
            'ts':     pl.Series('ts', [
                datetime.datetime(2025, 1, 1, tzinfo=datetime.timezone.utc),
                datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc),
                datetime.datetime(2025, 1, 3, tzinfo=datetime.timezone.utc),
            ], dtype=pl.Datetime('us', time_zone='UTC')),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df,
                    table_name='polars_symbol',
                    at='ts',
                    schema_overrides={'region': 'symbol'})
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertFalse(
            qi._debug_dataframe_pyarrow_loaded(),
            'polars + schema_overrides path must not lazy-import pyarrow')

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_symbols_list_no_pyarrow(self):
        if qi._debug_dataframe_pyarrow_loaded():
            self.skipTest(
                'an earlier test already lazy-loaded pyarrow inside this '
                'process; the no-pyarrow assertion only holds when this '
                'test runs first.')
        df = pl.DataFrame({
            'region': pl.Series('region', ['us-east', 'us-west', 'us-east']),
            'price':  pl.Series('price', [1.0, 2.0, 3.0], dtype=pl.Float64),
            'ts':     pl.Series('ts', [
                datetime.datetime(2025, 1, 1, tzinfo=datetime.timezone.utc),
                datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc),
                datetime.datetime(2025, 1, 3, tzinfo=datetime.timezone.utc),
            ], dtype=pl.Datetime('us', time_zone='UTC')),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df,
                    table_name='polars_symbols',
                    at='ts',
                    symbols=['region'])
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertFalse(
            qi._debug_dataframe_pyarrow_loaded(),
            'polars + symbols path must not lazy-import pyarrow')

    def test_schema_overrides_rejects_decimal_kind(self):
        with self.assertRaisesRegex(ValueError, 'kind'):
            with QwpAckServer() as server:
                client = qi.QuestDB.from_conf(_client_conf(server.port))
                try:
                    client.dataframe(
                        object(),
                        table_name='t',
                        at='ts',
                        schema_overrides={'x': ('decimal', 2)})
                finally:
                    client.close()

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_schema_overrides_ipv4(self):
        schema = pa.schema([
            pa.field('addr', pa.uint32()),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'addr': [0x0A000001, 0xC0A80101],
            'ts':   [_ts_us(2025, 1, 1), _ts_us(2025, 1, 2)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    table,
                    table_name='ipv4_log',
                    at='ts',
                    schema_overrides={'addr': 'ipv4'})
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_schema_overrides_uuid_on_binary(self):
        """polars has no fixed-size binary dtype — its ``Binary``
        columns export as Arrow ``BinaryView`` — so the ``'uuid'``
        claim is the only way a polars frame reaches a UUID column.
        The 16 bytes are canonical RFC 4122 and go out reversed."""
        import uuid as uuid_mod
        value = uuid_mod.UUID('123e4567-e89b-12d3-a456-426614174000')
        df = pl.DataFrame({
            'u':  pl.Series('u', [value.bytes], dtype=pl.Binary),
            'ts': pl.Series('ts', [
                datetime.datetime(2025, 1, 1, tzinfo=datetime.timezone.utc),
            ], dtype=pl.Datetime('us', time_zone='UTC')),
        })
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df,
                    table_name='polars_uuid',
                    at='ts',
                    schema_overrides={'u': 'uuid'})
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        payload = next(
            p for p in stats['binary_payloads']
            if int.from_bytes(p[6:8], 'little') > 0)
        self.assertIn(value.bytes[::-1], payload)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_schema_overrides_uuid_swaps_to_wire_order(self):
        """A ``'uuid'`` claim reads the column as canonical RFC 4122
        big-endian and byte-swaps it into QWP wire order (lo half LE,
        then hi half LE). Forwarding the bytes unchanged would corrupt
        every value, so pin the swap on the wire."""
        import uuid as uuid_mod
        value = uuid_mod.UUID('123e4567-e89b-12d3-a456-426614174000')
        schema = pa.schema([
            pa.field('u', pa.binary(16)),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'u': [value.bytes], 'ts': [_ts_us(2025, 1, 1)],
        }, schema=schema)
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    table,
                    table_name='uuids',
                    at='ts',
                    schema_overrides={'u': 'uuid'})
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        payload = next(
            p for p in stats['binary_payloads']
            if int.from_bytes(p[6:8], 'little') > 0)
        self.assertIn(value.bytes[::-1], payload)
        self.assertNotIn(value.bytes, payload)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_schema_overrides_long256_forwards_verbatim(self):
        """A ``'long256'`` claim forwards the 32 bytes unchanged —
        they are already little-endian limbs, low limb first."""
        value = bytes(range(32))
        schema = pa.schema([
            pa.field('l', pa.binary(32)),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'l': [value], 'ts': [_ts_us(2025, 1, 1)],
        }, schema=schema)
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    table,
                    table_name='long256s',
                    at='ts',
                    schema_overrides={'l': 'long256'})
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        payload = next(
            p for p in stats['binary_payloads']
            if int.from_bytes(p[6:8], 'little') > 0)
        self.assertIn(value, payload)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_schema_overrides_uuid_rejects_wrong_width(self):
        """A UUID claim requires 16-byte values; a 12-byte column is
        rejected rather than sending malformed rows. Twelve rather than
        eight: an 8-byte column is refused before any override is read
        (it is the shape of a polars `Object` column), so it would not
        reach the rule this test is about."""
        schema = pa.schema([
            pa.field('u', pa.binary(12)),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'u': [b'\x00' * 12], 'ts': [_ts_us(2025, 1, 1)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError,
                        "override 'uuid' is not applicable") as raised:
                    client.dataframe(
                        table,
                        table_name='t',
                        at='ts',
                        schema_overrides={'u': 'uuid'})
            finally:
                client.close()
        self.assertEqual(
            raised.exception.code, qi.QuestDBErrorCode.ArrowIngest)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_unclaimed_fsb16_is_binary_on_the_wire(self):
        """A 16-byte width claims nothing: without a UUID label or
        override the column is opaque bytes and goes out as BINARY
        (`0x17`), with its bytes verbatim rather than reversed."""
        import uuid as uuid_mod
        value = uuid_mod.UUID('123e4567-e89b-12d3-a456-426614174000')
        schema = pa.schema([
            pa.field('u', pa.binary(16)),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'u': [value.bytes], 'ts': [_ts_us(2025, 1, 1)],
        }, schema=schema)
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(table, table_name='opaque', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        payload = next(
            p for p in stats['binary_payloads']
            if int.from_bytes(p[6:8], 'little') > 0)
        self.assertIn(b'u\x17', payload)  # column name, then BINARY tag
        self.assertIn(value.bytes, payload)

    def _binary_column_payload(self, column):
        """Write a one-column table and return the frame that carries its
        row; the column must have gone out as BINARY (`0x17`)."""
        table = pa.table({'v': column})
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    table, table_name='opaque', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        payload = next(
            p for p in stats['binary_payloads']
            if int.from_bytes(p[6:8], 'little') > 0)
        self.assertIn(b'v\x17', payload)  # column name, then BINARY tag
        return payload

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_unclaimed_fsb_widths_other_than_8_are_binary_on_the_wire(self):
        """No fixed-size width claims a type: 4 and 12 bytes go out as
        BINARY, verbatim."""
        for width in (4, 12):
            with self.subTest(width=width):
                value = bytes(range(1, width + 1))
                payload = self._binary_column_payload(
                    pa.array([value], pa.binary(width)))
                self.assertIn(value, payload)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_fsb8_is_refused_and_variable_binary_is_its_remedy(self):
        """An 8-byte fixed-size column is refused, labelled or not: it is
        the shape of a polars `Object` column's handles, and nothing else
        tells genuine 8-byte values apart. The message points at
        variable-length binary, and the same values cast to it land as
        BINARY, verbatim."""
        value = b'\x01\x02\x03\x04\x05\x06\x07\x08'
        column = pa.array([value], pa.binary(8))
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError,
                        r"Bad column 'v': its values are 8 bytes each"
                        r"(.|\n)*pa\.binary\(\)") as raised:
                    client.dataframe(
                        pa.table({'v': column}), table_name='opaque',
                        at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(
            raised.exception.code,
            qi.QuestDBErrorCode.ArrowUnsupportedColumnKind)
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['binary_payloads'], [])

        payload = self._binary_column_payload(column.cast(pa.binary()))
        self.assertIn(value, payload)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_schema_overrides_rejects_unknown_kind(self):
        schema = pa.schema([
            pa.field('x', pa.int64()),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'x': [1, 2], 'ts': [_ts_us(2025, 1, 1), _ts_us(2025, 1, 2)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(ValueError, 'kind'):
                    client.dataframe(
                        table,
                        table_name='t',
                        at='ts',
                        schema_overrides={'x': 'bogus'})
            finally:
                client.close()

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_schema_overrides_rejects_bad_geohash_bits(self):
        schema = pa.schema([
            pa.field('loc', pa.int32()),
            pa.field('ts', pa.timestamp('us')),
        ])
        table = pa.Table.from_pydict({
            'loc': [1, 2], 'ts': [_ts_us(2025, 1, 1), _ts_us(2025, 1, 2)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(ValueError, 'geohash bits'):
                    client.dataframe(
                        table,
                        table_name='t',
                        at='ts',
                        schema_overrides={'loc': ('geohash', 0)})
            finally:
                client.close()


class TestPyArrowRecordBatchDirect(unittest.TestCase):

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_bare_record_batch_routes_via_table_wrap(self):
        schema = pa.schema([
            pa.field('v', pa.int64()),
            pa.field('ts', pa.timestamp('us')),
        ])
        batch = pa.RecordBatch.from_pydict({
            'v':  [1, 2, 3],
            'ts': [_ts_us(2025, 1, 1) + i for i in range(3)],
        }, schema=schema)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(batch, table_name='from_rb', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)


class TestPolarsWithoutPyarrow(unittest.TestCase):
    """Runs the no-pyarrow polars checks in a fresh interpreter, where no
    earlier test can have loaded pyarrow and turned them into skips."""

    @unittest.skipIf(pl is None, 'polars not installed')
    def test_polars_paths_do_not_load_pyarrow(self):
        import subprocess
        names = [
            f'test_client_capsule_path.TestSchemaOverrides.{name}'
            for name in (
                'test_polars_schema_overrides_ipv4_no_pyarrow',
                'test_polars_schema_overrides_symbol_no_pyarrow',
                'test_polars_symbols_list_no_pyarrow')]
        proc = subprocess.run(
            [sys.executable, '-m', 'unittest', '-v', *names],
            cwd=os.path.dirname(os.path.abspath(__file__)),
            capture_output=True, text=True, timeout=300)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertNotIn('skipped', proc.stderr)


class TestSchemaOverridesPandas(unittest.TestCase):

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    @unittest.skipIf(
        not PANDAS_HAS_ARROW_STREAM,
        'the pandas Arrow path needs pandas 2.2 or later')
    def test_arrow_backed_pandas_with_schema_overrides_ipv4(self):
        import pandas as pd
        df = pd.DataFrame({
            'addr': pd.Series(
                pa.array([0x0A000001, 0xC0A80101], type=pa.uint32()),
                dtype=pd.ArrowDtype(pa.uint32())),
            'ts': pd.Series(
                pa.array([_ts_us(2025, 1, 1), _ts_us(2025, 1, 2)],
                         type=pa.timestamp('us')),
                dtype=pd.ArrowDtype(pa.timestamp('us'))),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df,
                    table_name='ipv4_pandas',
                    at='ts',
                    schema_overrides={'addr': 'ipv4'})
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_numpy_backed_pandas_with_schema_overrides_raises(self):
        # A NumPy-backed column routes the frame to the NumPy planner,
        # which does not apply schema_overrides: passing them must raise
        # rather than silently ship the column with its default type.
        import pandas as pd
        df = pd.DataFrame({
            'addr': pd.Series([0x0A000001, 0xC0A80101], dtype='uint32'),
            'ts': pd.Series(
                pa.array([_ts_us(2025, 1, 1), _ts_us(2025, 1, 2)],
                         type=pa.timestamp('us')),
                dtype=pd.ArrowDtype(pa.timestamp('us'))),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.UnsupportedDataFrameShapeError,
                        '`schema_overrides` works only on input in Arrow '
                        'format') as caught:
                    client.dataframe(
                        df,
                        table_name='ipv4_pandas',
                        at='ts',
                        schema_overrides={'addr': 'ipv4'})
                # The message names the column that is not Arrow-backed
                # and leaves out the one that is.
                self.assertIn(
                    "In this DataFrame, these columns do not: 'addr'.",
                    str(caught.exception))
                self.assertEqual(server.snapshot()['qwp1_frames'], 0)
            finally:
                client.close()


class TestBenchFlushArrowBatch(unittest.TestCase):
    """Regression coverage equivalent to the old
    `_bench_dataframe_append_arrow_buffer` tests, migrated to the new
    `column_sender_flush_arrow_batch` path."""

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_uses_rust_classifier_accepts_uint_and_f16(self):
        import pandas as pd
        import numpy as np
        ts_type = pa.timestamp('ms', tz='UTC')
        df = pd.DataFrame({
            'ts': pd.Series(
                pa.array(
                    [1704067200000, 1704067201000, 1704067202000],
                    type=ts_type),
                dtype=pd.ArrowDtype(ts_type)),
            'u8': pd.Series(
                pa.array([1, 2, None], type=pa.uint8()),
                dtype=pd.ArrowDtype(pa.uint8())),
            'u16': pd.Series(
                pa.array([1000, None, 3000], type=pa.uint16()),
                dtype=pd.ArrowDtype(pa.uint16())),
            'u64': pd.Series(
                pa.array([1, 2 ** 63 - 1, None], type=pa.uint64()),
                dtype=pd.ArrowDtype(pa.uint64())),
            'f16': pd.Series(
                pa.array(np.array([1.5, 2.5, 3.5], dtype=np.float16),
                         type=pa.float16()),
                dtype=pd.ArrowDtype(pa.float16())),
        })
        batch = pa.RecordBatch.from_pandas(df, preserve_index=False)
        with QwpAckServer() as server:
            result = qi._bench_dataframe_flush_arrow_batch(
                batch,
                table_name='trades',
                at='ts',
                conf=_client_conf(server.port),
                iterations=2)
        self.assertEqual(result['iterations'], 2)
        self.assertEqual(result['row_count'], 3)
        self.assertEqual(result['col_count'], 5)
        self.assertEqual(result['completed'], 2)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_rejects_uint64_above_i64_max(self):
        import pandas as pd
        ts_type = pa.timestamp('ms', tz='UTC')
        df = pd.DataFrame({
            'ts': pd.Series(
                pa.array([1704067200000, 1704067201000], type=ts_type),
                dtype=pd.ArrowDtype(ts_type)),
            'u64': pd.Series(
                pa.array([1, 2 ** 63], type=pa.uint64()),
                dtype=pd.ArrowDtype(pa.uint64())),
        })
        batch = pa.RecordBatch.from_pandas(df, preserve_index=False)
        with QwpAckServer() as server:
            with self.assertRaisesRegex(
                    qi.QuestDBError,
                    r'UInt64 value 9223372036854775808 .* does not fit QuestDB LONG'):
                qi._bench_dataframe_flush_arrow_batch(
                    batch,
                    table_name='trades',
                    at='ts',
                    conf=_client_conf(server.port),
                    iterations=1)


class TestCapsulePathPolarsMissing(unittest.TestCase):

    def test_non_polars_non_arrow_falls_through(self):
        """A bare object without `__arrow_c_stream__` and not polars / not
        pandas falls through the capsule + pyarrow paths and raises.
        """
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaises((TypeError, qi.QuestDBError)):
                    client.dataframe(object(), table_name='t', at=None)
            finally:
                client.close()


class TestWriterMixingInOneChunk(unittest.TestCase):
    """Plan Q3: confirm a pandas DataFrame containing simultaneously a
    pyobj-sniffed column (string), an Arrow-backed narrow integer
    (i8_arrow), and a numpy-direct column (int64) all coexist in one
    `column_sender_chunk` and produce a valid wire frame."""

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyobj_str_arrow_i8_numpy_i64_mix(self):
        import pandas as pd
        import numpy as np
        df = pd.DataFrame({
            'name': pd.Series(['alpha', 'beta', None], dtype='object'),
            'rank': pd.Series(
                pa.array([1, -1, 7], type=pa.int8()),
                dtype=pd.ArrowDtype(pa.int8())),
            'qty':  pd.Series([100, 200, 300], dtype='int64'),
            'ts':   pd.Series([
                pd.Timestamp('2025-01-01 00:00:00'),
                pd.Timestamp('2025-01-01 00:00:01'),
                pd.Timestamp('2025-01-01 00:00:02')],
                dtype='datetime64[ns]'),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(df, table_name='mixed', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertGreaterEqual(stats['qwp1_frames'], 1)


class TestPandasPlannerRouting(unittest.TestCase):
    """Pandas object columns use the manual dataframe planner; Arrow-backed
    pandas columns can use the capsule route."""

    @unittest.skipIf(
        pl is None or pa is None or pd is None,
        'polars/pyarrow/pandas not installed')
    def test_planner_refuses_polars_object_handles(self):
        """An 8-byte fixed-size binary column -- here a polars `Object`
        column's handles carried into pandas -- is refused by the manual
        planner, which a NumPy column alongside it selects. It never
        reaches the stream schema check, so the planner holds the same
        rule, with the code 5.0 refused it with."""
        import numpy as np
        frame = pl.DataFrame({'id': [uuid.uuid4(), uuid.uuid4()]})
        df = frame.to_arrow().to_pandas(types_mapper=pd.ArrowDtype)
        df['k'] = np.array([1, 2], dtype='int64')
        with QwpAckServer(record_payloads=True) as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaisesRegex(
                        qi.QuestDBError,
                        "Bad column 'id': its values are 8 bytes each"
                        ) as raised:
                    client.dataframe(
                        df, table_name='obj_t', at=qi.ServerTimestamp)
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(
            raised.exception.code,
            qi.QuestDBErrorCode.ArrowUnsupportedColumnKind)
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['binary_payloads'], [])

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_arrow_backed_pandas_uses_capsule_without_overrides(self):
        import numpy as np
        import pandas as pd
        ts_type = pa.timestamp('ms', tz='UTC')
        df = pd.DataFrame({
            'ts': pd.Series(
                pa.array(
                    [1704067200000, 1704067201000, 1704067202000],
                    type=ts_type),
                dtype=pd.ArrowDtype(ts_type)),
            'u64': pd.Series(
                pa.array([1, 2 ** 63 - 1, None], type=pa.uint64()),
                dtype=pd.ArrowDtype(pa.uint64())),
            'f16': pd.Series(
                pa.array(np.array([1.5, 2.5, 3.5], dtype=np.float16),
                         type=pa.float16()),
                dtype=pd.ArrowDtype(pa.float16())),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(df, table_name='arrow_pandas', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['accepted_connections'], 1)
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_arrow_backed_pandas_symbol_override_uses_capsule(self):
        import pandas as pd
        ts_type = pa.timestamp('us', tz='UTC')
        df = pd.DataFrame({
            'ts': pd.Series(
                pa.array([1704067200000000, 1704067201000000],
                         type=ts_type),
                dtype=pd.ArrowDtype(ts_type)),
            'region': pd.array(
                pa.array(['us-east', 'us-west'], type=pa.string()),
                dtype=pd.ArrowDtype(pa.string())),
            'v': pd.Series(
                pa.array([1, 2], type=pa.int64()),
                dtype=pd.ArrowDtype(pa.int64())),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='arrow_pandas_symbols',
                    at='ts', symbols=['region'])
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['accepted_connections'], 1)
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_arrow_backed_pandas_index_is_not_expanded_up_front(self):
        try:
            import tracemalloc
        except ImportError:
            self.skipTest('needs tracemalloc')
        import numpy as np
        import pandas as pd

        def frame(n):
            return pd.DataFrame(
                {'v': pd.array(
                    np.arange(n), dtype=pd.ArrowDtype(pa.int64()))},
                index=pd.MultiIndex.from_arrays(
                    [np.arange(n), np.arange(n) % 97], names=['a', 'b']))

        df = frame(50_000)
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    frame(10), table_name='multi_index',
                    at=qi.ServerTimestamp)
                tracemalloc.start()
                try:
                    client.dataframe(
                        df, table_name='multi_index',
                        at=qi.ServerTimestamp, max_rows_per_batch=1024)
                    _, peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertLess(peak, 512 * 1024)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pandas_batches_are_converted_once(self):
        import numpy as np
        import pandas as pd
        import pyarrow.pandas_compat as pandas_compat
        n = 10_000
        v = pd.array(np.arange(n), dtype=pd.ArrowDtype(pa.int64()))
        labels = pd.Index([f'k{i}' for i in range(n)], dtype=object)
        parents = {
            'categorical': pd.DataFrame(
                {'v': v}, index=pd.CategoricalIndex(labels, name='k')),
            'object multi': pd.DataFrame(
                {'v': v}, index=pd.MultiIndex.from_arrays(
                    [labels, np.arange(n)], names=['k', 'j'])),
        }
        counts = {'converted': 0, 'inferred': 0}
        real_to_arrays = pandas_compat.dataframe_to_arrays
        real_to_types = pandas_compat.dataframe_to_types

        def to_arrays(*args, **kwargs):
            counts['converted'] += 1
            return real_to_arrays(*args, **kwargs)

        def to_types(*args, **kwargs):
            counts['inferred'] += 1
            return real_to_types(*args, **kwargs)

        pandas_compat.dataframe_to_arrays = to_arrays
        pandas_compat.dataframe_to_types = to_types
        try:
            with QwpAckServer() as server:
                client = qi.QuestDB.from_conf(_client_conf(server.port))
                try:
                    for shape, parent in parents.items():
                        for rows, batches in ((64, 1), (3000, 3)):
                            for symbols in ('auto', False, [], ['k'], True):
                                with self.subTest(
                                        index=shape, rows=rows,
                                        symbols=symbols):
                                    counts.update(converted=0, inferred=0)
                                    client.dataframe(
                                        parent.iloc[:rows],
                                        table_name='pandas_batches',
                                        at=qi.ServerTimestamp,
                                        symbols=symbols,
                                        max_rows_per_batch=1024)
                                    self.assertEqual(
                                        counts,
                                        {'converted': batches,
                                         'inferred': 0})
                finally:
                    client.close()
                stats = server.snapshot()
        finally:
            pandas_compat.dataframe_to_arrays = real_to_arrays
            pandas_compat.dataframe_to_types = real_to_types
        self.assertEqual(stats['errors'], [])

    @unittest.skipIf(
        pa is None or pd is None
        or not hasattr(pd.DataFrame, '__arrow_c_stream__'),
        'needs pyarrow and pandas >= 2.2')
    def test_arrow_backed_pandas_needs_pyarrow_14(self):
        from unittest import mock

        class PreStreamTable:
            pass

        df = pd.DataFrame(
            {'v': pd.array([1, 2], dtype=pd.ArrowDtype(pa.int64()))})
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with mock.patch.object(pa, 'Table', PreStreamTable):
                    with self.assertRaisesRegex(ImportError, '14.0.0'):
                        client.dataframe(
                            df, table_name='t', at=qi.ServerTimestamp)
            finally:
                client.close()

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_mixed_arrow_numpy_symbol_override_uses_manual(self):
        # A numpy column routes the whole frame to the manual planner; the
        # Arrow string column overridden to SYMBOL is ingested via the
        # arrow-import symbol path (force_symbol).
        import pandas as pd
        ts_type = pa.timestamp('us', tz='UTC')
        df = pd.DataFrame({
            'ts': pd.Series(
                pa.array([1704067200000000, 1704067201000000],
                         type=ts_type),
                dtype=pd.ArrowDtype(ts_type)),
            'region': pd.array(
                pa.array(['us-east', 'us-west'], type=pa.string()),
                dtype=pd.ArrowDtype(pa.string())),
            'v': pd.Series([1, 2], dtype='int64'),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                client.dataframe(
                    df, table_name='mixed_arrow_symbols',
                    at='ts', symbols=['region'])
            finally:
                client.close()
            stats = server.snapshot()
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['accepted_connections'], 1)
        self.assertGreaterEqual(stats['qwp1_frames'], 1)

    @unittest.skipIf(pa is None, 'pyarrow not installed')
    def test_pyobj_str_bad_cell_fails_before_borrowing_conn(self):
        import pandas as pd
        df_bad = pd.DataFrame({
            'name': pd.Series(['alpha', 12345, None], dtype='object'),
            'ts': pd.Series([
                pd.Timestamp('2025-01-01 00:00:00'),
                pd.Timestamp('2025-01-01 00:00:01'),
                pd.Timestamp('2025-01-01 00:00:02')],
                dtype='datetime64[ns]'),
        })
        df_good = pd.DataFrame({
            'name': pd.Series(['x', 'y'], dtype='object'),
            'ts': pd.Series([
                pd.Timestamp('2025-01-02 00:00:00'),
                pd.Timestamp('2025-01-02 00:00:01')],
                dtype='datetime64[ns]'),
        })
        with QwpAckServer() as server:
            client = qi.QuestDB.from_conf(_client_conf(server.port))
            try:
                with self.assertRaises(qi.QuestDBError):
                    client.dataframe(df_bad, table_name='t', at='ts')
                client.dataframe(df_good, table_name='t', at='ts')
            finally:
                client.close()
            stats = server.snapshot()
        # The bad pandas frame fails during manual-plan validation before a
        # connection is borrowed. The good frame is the only publish.
        self.assertEqual(stats['errors'], [])
        self.assertEqual(stats['accepted_connections'], 1)
        self.assertGreaterEqual(stats['qwp1_frames'], 1)


if __name__ == '__main__':
    unittest.main()
