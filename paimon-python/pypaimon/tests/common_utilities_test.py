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

from dataclasses import dataclass, field
from datetime import timedelta
from typing import List, Optional

import pytest

from pypaimon.common.json_util import JSON, json_field, json_field_with_codec
from pypaimon.common.memory_size import MemorySize
from pypaimon.execution.common import commit_options
from pypaimon.common.options import ConfigOption, ConfigOptions, CoreOptions, Description, Options
from pypaimon.common.options.options_utils import OptionsUtils
from pypaimon.common.time_utils import parse_duration, parse_duration_nanos


def test_direct_and_fluent_options_share_conversion_and_defaults():
    direct = ConfigOption("count", int, description="Items", default_value=4)
    fluent = ConfigOptions.key("count").long_type().default_value(4).with_description("Items")
    assert direct == fluent
    assert direct.description() == fluent.description() == Description("Items")
    for option in (direct, fluent):
        assert Options({"count": "5"}).get(option) == 5
        assert Options({"count": None}).get(option, 0) == 0
        assert Options({}).get(option) == 4
    assert commit_options.commit_timeout(CoreOptions.from_dict({"commit.timeout": "1500micro"})) == 2


@pytest.mark.parametrize("key, read", [
    ("commit.timeout", commit_options.commit_timeout),
    ("commit.min-retry-wait", commit_options.min_retry_wait),
    ("commit.max-retry-wait", commit_options.max_retry_wait),
])
def test_commit_durations_preserve_whole_milliseconds(key, read):
    assert read(CoreOptions.from_dict({key: "1001ms"})) == 1001
    assert read(CoreOptions.from_dict({key: timedelta(microseconds=1999)})) == 1
    assert read(CoreOptions.from_dict({key: timedelta(microseconds=-1999)})) == -1


def test_option_enabled_preserves_strict_boolean_conversion():
    assert OptionsUtils.is_enabled(" yes ")
    assert not OptionsUtils.is_enabled("off")
    assert not OptionsUtils.is_enabled(None)
    assert not OptionsUtils.is_enabled("unknown")
    with pytest.raises(ValueError):
        OptionsUtils.convert_to_boolean("unknown")


def test_table_options_use_one_map_and_keep_overrides_local():
    from pypaimon.table.table import TableOptions

    options = TableOptions({"bucket": "3", "scan.tag-name": "v1"})
    assert options.get(CoreOptions.BUCKET) == 3
    assert options.contains(CoreOptions.SCAN_TAG_NAME)
    assert options.with_overrides({"scan.tag-name": None}) == {"bucket": "3"}
    local = options.copy()
    local.set(CoreOptions.BUCKET, 5)
    assert options() == {"bucket": "3", "scan.tag-name": "v1"}


@pytest.mark.parametrize("value,millis", [
    (timedelta(0), 0), (timedelta(seconds=3), 3000), (timedelta(days=1, milliseconds=250), 86_400_250),
    (timedelta(microseconds=1500), 2), (timedelta(microseconds=2500), 2), (timedelta(microseconds=501500), 502),
])
def test_duration_option_round_trip(value, millis):
    options = CoreOptions.from_dict({})
    options.set(commit_options.COMMIT_TIMEOUT, value)
    assert options.get(commit_options.COMMIT_TIMEOUT) == timedelta(milliseconds=millis)
    assert commit_options.commit_timeout(options) == millis


def test_timedelta_serialization_respects_option_type():
    duration = ConfigOptions.key("delay").duration_type().no_default_value()
    text = ConfigOptions.key("label").string_type().no_default_value()
    options = Options({})
    value = timedelta(microseconds=1500)
    options.set(duration, value)
    options.set(text, value)
    assert parse_duration_nanos(options.to_map()["delay"]) == 1_500_000
    assert options.get(text) == str(value)


def test_python_file_size_defaults_and_overrides():
    from pypaimon.execution.python.common import table_options

    options = CoreOptions.from_dict({})
    mb = 1024 * 1024
    assert table_options.target_file_size(options, has_primary_key=True) == 128 * mb
    assert table_options.target_file_size(options) == 256 * mb
    options.set(table_options.TARGET_FILE_SIZE, "16 mb")
    for key in (table_options.BLOB_TARGET_FILE_SIZE, table_options.VECTOR_TARGET_FILE_SIZE):
        assert table_options.target_file_size(options, file_option=key) == 16 * mb
        options.set(key, "8 mb")
        assert table_options.target_file_size(options, file_option=key) == 8 * mb
        assert table_options.target_file_size(options) == 16 * mb


@pytest.mark.parametrize("text,nanos,millis", [
    ("3", 3_000_000, 3), (" 1 DAY ", 86_400_000_000_000, 86_400_000),
    ("1ns", 1, 0), ("500µs", 500_000, 0), ("1500micro", 1_500_000, 2), ("2500micro", 2_500_000, 2),
])
def test_duration_units_and_precision(text, nanos, millis):
    assert parse_duration_nanos(text) == nanos
    assert parse_duration(text) == millis


@pytest.mark.parametrize("text,size,formatted", [
    ("0", 0, "0 bytes"), ("3 B", 3, "3 bytes"), ("1025k", 1025 << 10, "1025 kb"),
    (" 2 MEBIBYTES ", 2 << 20, "2 mb"), ("1024mb", 1 << 30, "1 gb"),
    ("1tb", 1 << 40, "1099511627776 bytes"),
])
def test_size_parsing_and_option_serialization(text, size, formatted):
    option = ConfigOption("size", MemorySize)
    options = Options({"size": text})
    value = options.get(option)
    assert value == MemorySize.of_bytes(size)
    options.set(option, value)
    assert options.to_map()["size"] == formatted
    assert options.get(option) == value


def test_json_distinguishes_missing_null_and_nested_values():
    @dataclass
    class Child:
        count: int = json_field("itemCount")

    @dataclass
    class Parent:
        children: Optional[List[Child]]
        value: Optional[int] = json_field("value", metadata={"json_missing_default": 7})
        encoded: Optional[int] = json_field_with_codec("token", str, int)
        ignored: str = field(default="hidden", metadata={"json_ignore": True})

    payload = {"children": [{"itemCount": 3}], "token": "8", "ignored": "input", "extra": True}
    parsed = JSON.from_dict(payload, Parent)
    assert parsed == Parent([Child(3)], 7, 8)
    assert JSON.to_dict(parsed) == {"children": [{"itemCount": 3}], "value": 7, "token": "8"}
    assert JSON.from_dict({"children": None, "value": None, "token": None}, Parent) == Parent(None, None)
