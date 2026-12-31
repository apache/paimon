################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Public MERGE INTO API for Paimon data-evolution tables."""

from dataclasses import dataclass
from typing import Any, List, Mapping, Optional, Sequence, Union

from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER, validate_commit_identifier
from pypaimon.table.sink import BatchCommitMessage

__all__ = [
    "merge_into",
    "WhenMatched",
    "WhenNotMatched",
    "source_col",
    "target_col",
    "lit",
]


SetSpec = Union[str, Mapping[str, Any]]
OnSpec = Union[Sequence[str], Mapping[str, str]]


@dataclass(frozen=True)
class SourceColumnRef:
    column: str


@dataclass(frozen=True)
class TargetColumnRef:
    column: str


@dataclass(frozen=True)
class LiteralValue:
    value: Any


def source_col(name: str) -> SourceColumnRef:
    return SourceColumnRef(name)


def target_col(name: str) -> TargetColumnRef:
    return TargetColumnRef(name)


def lit(value: Any) -> LiteralValue:
    return LiteralValue(value)


class WhenMatched:
    """Matched UPDATE/DELETE clause; callable SET values consume t./s. Arrow columns."""

    def __init__(
            self,
            action: str,
            *,
            update: Optional[SetSpec] = None,
            condition: Optional[str] = None):
        if action not in ("update", "delete"):
            raise ValueError("WhenMatched action must be 'update' or 'delete'.")
        if action == "update" and update is None:
            raise ValueError("WhenMatched.update requires an update spec.")
        if action == "delete" and update is not None:
            raise ValueError("WhenMatched.delete must not specify update.")
        self.update = update
        self.condition = condition
        self.delete = action == "delete"

    @classmethod
    def update(
            cls,
            update: SetSpec = "*",
            condition: Optional[str] = None):
        return cls("update", update=update, condition=condition)

    @classmethod
    def delete(cls, condition: Optional[str] = None):
        return cls("delete", condition=condition)


@dataclass
class WhenNotMatched:
    """INSERT clause; callable values consume s. Arrow columns and return Arrow arrays."""

    insert: SetSpec
    condition: Optional[str] = None


def merge_into(
    target_table,
    source: Any,
    *,
    on: OnSpec,
    when_matched: Sequence[WhenMatched] = (),
    when_not_matched: Sequence[WhenNotMatched] = (),
    commit_user: str,
    commit_identifier: int = BATCH_COMMIT_IDENTIFIER,
) -> List[BatchCommitMessage]:
    """Prepare MERGE INTO commit messages in the current Python process.

    The returned messages must be committed by the caller's matching
    ``TableCommit``.

    SET and INSERT mappings may contain callables accepting an Arrow table
    with qualified ``t.`` target and ``s.`` source columns (INSERT has only
    source columns). Each callable evaluates the rows selected by its clause
    and returns an Arrow Array or ChunkedArray of the same length. Empty
    clauses do not invoke callbacks; callback errors propagate to the caller.
    """
    commit_identifier = validate_commit_identifier(commit_identifier)
    from pypaimon.execution.common.merge_inputs import prepare_merge
    from pypaimon.write.table_update import BatchTableUpdate, StreamTableUpdate
    update = BatchTableUpdate if commit_identifier == BATCH_COMMIT_IDENTIFIER else StreamTableUpdate
    return prepare_merge(update(target_table, commit_user), source, on, when_matched, when_not_matched,
                         commit_identifier)
