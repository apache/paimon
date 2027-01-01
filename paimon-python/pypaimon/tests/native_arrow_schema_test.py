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
from pypaimon.ray.split_provider import PreResolvedSplitProvider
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
