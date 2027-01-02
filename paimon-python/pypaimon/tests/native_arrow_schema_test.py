# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Table-facing adapters must use the native schema even for types without a Python mapping."""

import json
import pickle
from types import SimpleNamespace

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.cli.cli_table import cmd_table_import
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.read_projection import table_arrow_schema
from pypaimon.multimodal.connection import MultimodalConnection, connect
from pypaimon.multimodal.lerobot.episode_scan import _EpisodePlan
from pypaimon.multimodal.temporal import TemporalAlignment
from pypaimon.ray.datasource import RayDatasource
from pypaimon.ray.split_provider import CatalogSplitProvider, PreResolvedSplitProvider
from pypaimon.schema.data_types import AtomicType, DataField, MultisetType

pytestmark = pytest.mark.execution_defaults


@pytest.fixture
def events(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('default', True)
    catalog.create_table('default.events', Schema([
        DataField(0, 'episode_index', AtomicType('INT', False)),
        DataField(1, 'ts', AtomicType('BIGINT', True), 'event time'),
        DataField(2, 'bag', MultisetType(False, AtomicType('STRING', False))),
    ], options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}), False)
    return MultimodalConnection(catalog).get_table('events')


def test_declared_schema_accepts_field_iterators(events):
    table = events.raw_table
    expected = table.new_read_builder().arrow_schema()
    assert table_arrow_schema(table, iter(table.fields)).equals(expected, check_metadata=True)
    provider = PreResolvedSplitProvider(table, [], iter(table.fields))
    assert provider.arrow_schema().equals(expected, check_metadata=True)
    assert [field.name for field in provider.read_type()] == expected.names


def test_multimodal_multiset_round_trip(events):
    raw = events.raw_table
    schema = raw.new_read_builder().arrow_schema()
    batch = pa.table({'episode_index': [1], 'ts': [10], 'bag': [[('apple', 2)]]}, schema=schema)
    events.add(batch)
    assert events.scan().to_arrow().to_pylist() == batch.to_pylist()
    for columns in (['ts', 'episode_index'], schema.names):
        query = events.scan().select(columns)
        aligned = TemporalAlignment(query, on='ts', by=['episode_index'])
        assert aligned.schema.names == columns
        assert aligned.to_arrow().to_pylist() == batch.select(columns).to_pylist()


def test_episode_schema_with_no_selected_episodes(events):
    plan = _EpisodePlan(frames=None, table=events.raw_table, dataset_id=None,
                        episodes=[], projection=['bag'], video_columns=[])
    assert plan.output_schema.names == ['bag']
    assert pa.types.is_map(plan.output_schema.field('bag').type)


def test_cli_imports_multiset_from_json(events, tmp_path):
    config = tmp_path / 'paimon.yaml'
    config.write_text(json.dumps({'warehouse': str(tmp_path), 'native.enabled': True}))
    data = tmp_path / 'events.json'
    data.write_text('[{"episode_index": 1, "ts": 10, "bag": {"apple": 2}}]')
    cmd_table_import(SimpleNamespace(config=str(config), table='default.events', input=str(data)))
    assert events.scan().to_arrow().to_pylist() == [{'episode_index': 1, 'ts': 10, 'bag': [('apple', 2)]}]


def test_ray_read_task_preserves_column_comments_with_and_without_rows(tmp_path):
    connection = connect(options={'warehouse': str(tmp_path), 'native.enabled': True})
    field = pa.field('ts', pa.int64(), metadata={b'description': b'event time'})
    table = connection.create_table('times', schema=pa.schema([field]), data=[{'ts': 10}]).raw_table
    builder = table.new_read_builder().with_projection(['ts'])
    splits = builder.new_scan().plan()
    expected = builder.arrow_schema()
    assert expected.field('ts').metadata == {b'description': b'event time'}
    # Use the same split so the filtered case also runs the worker read task.
    for predicate, values in ((None, [10]), (PredicateBuilder(table.fields).less_than('ts', 0), [])):
        provider = PreResolvedSplitProvider(table, splits, builder.read_type(), predicate)
        task, = RayDatasource(provider).get_read_tasks(1)
        block, = task()
        assert block.schema.equals(expected, check_metadata=True)
        assert block.column('ts').to_pylist() == values


def test_native_table_uses_sdk_fields_without_decoding_types(tmp_path, monkeypatch):
    from pypaimon import Table
    from pypaimon.schema.data_types import DataTypeParser
    from pypaimon.schema.schema_change import SchemaChange
    from pypaimon.schema.table_schema import TableSchema
    import pypaimon_rust

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('db', True)
    nested = pa.field('label', pa.string(), metadata={'description': 'nested label'})
    catalog.create_table('db.events', Schema.from_pyarrow_schema(
        pa.schema([('dt', pa.string()), ('id', pa.int64()), ('payload', pa.struct([nested]))]),
        partition_keys=['dt'], primary_keys=['dt', 'id'], options={'bucket': '1'}, comment='events'), False)

    def unexpected(*args, **kwargs):
        raise AssertionError('Native schema was decoded or serialized in Python')

    with monkeypatch.context() as guard:
        guard.setattr(TableSchema, 'from_json', unexpected)
        guard.setattr(DataTypeParser, 'parse_data_type', unexpected)
        guard.setattr(DataField, 'to_dict', unexpected)
        table = catalog.get_table('db.events')
        assert isinstance(table, Table)
        assert isinstance(table.schema(), pypaimon_rust.TableSchema)
        assert isinstance(table.table_schema, pypaimon_rust.TableSchema)
        assert table.table_schema == table.schema()
        assert all(isinstance(field, pypaimon_rust.DataField) for field in table.fields)
        assert table.fields == table.table_schema.fields
        assert table.field_dict['id'] == table.fields[1]
        assert table.primary_keys_fields == table.fields[:2]
        assert table.partition_keys_fields == table.fields[:1]
        assert table.row_type().fields == table.fields
        assert table.fields is not table.fields
        assert table.field_dict is not table.field_dict
        projected = table.new_read_builder().with_projection(['payload'])
        assert projected.read_type() == projected._output_fields() == [table.fields[2]]
        assert table.new_read_builder().new_predicate_builder().equal('id', 1).index == 1
        assert table.full_name() == 'db.events'
        assert table.field_names == ['dt', 'id', 'payload']
        assert table.partition_keys == ['dt']
        assert table.primary_keys == ['dt', 'id']
        assert table.trimmed_primary_keys == ['id']
        assert table.comment() == 'events'
        assert table.new_read_builder().arrow_schema().names == table.field_names
        copied = table.copy({'read.parallelism': '2'})
        assert copied.options()['read.parallelism'] == '2'
        assert Table.from_path(table.location()).field_names == table.field_names
        assert table_arrow_schema(copied).equals(table_arrow_schema(table), check_metadata=True)

    restored = pickle.loads(pickle.dumps(copied))
    assert isinstance(restored.schema(), pypaimon_rust.TableSchema)
    assert restored.schema().to_schema() == copied.schema().to_schema()
    assert isinstance(restored.table_schema, pypaimon_rust.TableSchema)
    assert restored.table_schema == restored.schema()
    assert restored.fields == restored.schema().fields
    assert isinstance(restored.field_dict['id'], pypaimon_rust.DataField)
    assert restored.row_type().fields == table.fields
    assert restored.fields[1].data_type() == 'BIGINT NOT NULL'
    assert restored.primary_keys_fields == restored.fields[:2]
    assert restored.trimmed_primary_keys_fields == restored.fields[1:2]
    assert restored.partition_keys_fields == restored.fields[:1]

    with monkeypatch.context() as guard:
        guard.setattr(TableSchema, 'from_json', unexpected)
        assert isinstance(table.schema_manager, pypaimon_rust.SchemaManager)
        catalog.alter_table('db.events', [SchemaChange.add_column('score', AtomicType('INT'))])
        latest = table.copy_with_latest_schema()
        assert latest.field_names[-1] == 'score'
        assert latest.table_schema == latest.schema()
        assert latest.fields[:-1] == table.fields
        assert latest.field_dict['score'].data_type() == 'INT'
        assert 'score' not in table.field_dict
        changed = latest.schema_manager.commit_changes([SchemaChange.rename_column('score', 'points')])
        assert changed.fields[-1].name == 'points'
        assert latest.schema_manager.get_schema(changed.id) == changed
        assert latest.schema_manager.list_all(-1) == []
        pinned = latest.copy_with_snapshot(None)
        with pytest.raises(ValueError, match='historical'):
            pinned.schema_manager.copy_with_branch('main').commit_changes([SchemaChange.drop_column('points')])
        assert latest.schema_manager.latest() == changed


def test_default_arrow_read_does_not_convert_python_fields(events, monkeypatch):
    from pypaimon.schema.data_types import DataTypeParser

    batch = pa.table({'episode_index': [1], 'ts': [10], 'bag': [[('apple', 2)]]},
                     schema=events.raw_table.new_read_builder().arrow_schema())
    events.add(batch)

    def unexpected(*args):
        raise AssertionError('Default Arrow read materialized Python fields')

    monkeypatch.setattr(DataTypeParser, 'parse_data_type', unexpected)
    table = events.raw_table.copy({})
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    read = pickle.loads(pickle.dumps(builder.new_read()))
    assert read._read_options.read_type is None
    assert read._read_options.output_schema().names == batch.schema.names
    assert read.to_arrow(plan).to_pylist() == batch.to_pylist()
    projected = table.new_read_builder().with_projection(['ts']).with_filter(
        PredicateBuilder(table.fields).equal('ts', 10))
    assert projected.new_read().to_arrow(projected.new_scan().plan()).to_pydict() == {'ts': [10]}

    provider = CatalogSplitProvider(table.full_name(), table.catalog_context().options.to_map())
    assert provider.arrow_schema().names == batch.schema.names
    worker = provider.reader_factory(None)()
    assert worker.to_arrow(provider.read_input()).to_pylist() == batch.to_pylist()


def test_native_append_schema_has_no_primary_keys(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('db', True)
    catalog.create_table('db.t', Schema.from_pyarrow_schema(pa.schema([('id', pa.int32())])), False)
    table = catalog.get_table('db.t')
    assert table.primary_keys == table.trimmed_primary_keys == []
    assert table.primary_keys_fields == table.trimmed_primary_keys_fields == []
    assert not table.is_primary_key_table
    assert table.table_schema.bucket_keys == ['id']
