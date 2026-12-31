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

"""Typed companion SDK doubles for transport tests that do not load Rust."""

from dataclasses import dataclass
from types import ModuleType


@dataclass(frozen=True)
class MergeAssignment:
    kind: str
    value: object

    @classmethod
    def source_column(cls, name):
        return cls('source', name)

    @classmethod
    def target_column(cls, name):
        return cls('target', name)

    @classmethod
    def literal(cls, value):
        return cls('literal', value)

    @classmethod
    def function(cls, function):
        return cls('function', function)


@dataclass(frozen=True)
class WhenMatched:
    assignments: dict
    condition: object
    action: str

    @classmethod
    def update(cls, assignments, condition=None):
        assert all(isinstance(value, MergeAssignment) for value in assignments.values())
        return cls(dict(assignments), condition, 'update')

    @classmethod
    def delete(cls, condition=None):
        return cls({}, condition, 'delete')


@dataclass(frozen=True)
class WhenNotMatched:
    assignments: dict
    condition: object = None

    def __post_init__(self):
        assert all(isinstance(value, MergeAssignment) for value in self.assignments.values())


class MergePlan:
    @staticmethod
    def normalize_on(on):
        return list(on), list(on.values()) if isinstance(on, dict) else list(on)

    @staticmethod
    def validate_source_columns(names, keys, required, *, table_source=False):
        assert required.issubset(set(names).union(keys if table_source else ()))

    @classmethod
    def prepare(cls, names, on, matched, inserts, *, partition_keys, source_columns, same_view):
        targets, sources = cls.normalize_on(on)
        pairs = list(zip(targets, sources))
        self_merge = same_view and targets == sources == ['_ROW_ID']
        updates, appends, required = cls.prepare_clauses(
            names, dict(pairs), matched, inserts, partition_keys=partition_keys, self_merge=self_merge)
        if source_columns is not None:
            cls.validate_source_columns(source_columns, sources, required, table_source=True)
        from types import SimpleNamespace
        return SimpleNamespace(on=pairs, matched=updates, inserts=appends, self_merge=self_merge)

    @staticmethod
    def prepare_clauses(names, on, matched, inserts, *, partition_keys, self_merge):
        return (
            [WhenMatched.delete(condition) if spec is None else WhenMatched.update(spec, condition)
             for condition, spec in matched],
            [WhenNotMatched(spec, condition) for condition, spec in inserts],
            set(),
        )


def merge_sdk_module():
    module = ModuleType('pypaimon_rust.datafusion')
    module.MergePlan = MergePlan
    module.MergeAssignment = MergeAssignment
    module.WhenMatched = WhenMatched
    module.WhenNotMatched = WhenNotMatched
    return module
