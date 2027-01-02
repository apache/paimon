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

"""Shared reader ownership, row selection and read options."""

from dataclasses import dataclass, fields
from typing import List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from pypaimon.common.predicate import Predicate
    from pypaimon.common.read_projection import OutputProjection
    from pypaimon.schema.data_types import DataField
    from pypaimon.table.table import Table


MAX_TOTAL_BLOB_WORKERS = 64


@dataclass(eq=False, repr=False, frozen=True)
class ReadOptions:
    """Portable inputs for worker reads. Runtime handles stay in the creating process."""

    table: "Table"
    predicate: Optional["Predicate"]
    read_type: Optional[List["DataField"]]
    include_row_kind: bool = False
    output_projection: Optional["OutputProjection"] = None
    limit: Optional[int] = None
    update_read: bool = False

    @property
    def _read_options(self):
        return self


def managed_arrow_reader(read, splits, **options):
    """Python streams also own their generator. Native Arrow streams own all resources."""
    open_reader = getattr(read, '_to_managed_arrow_batch_reader', None) or read.to_arrow_batch_reader
    return open_reader(splits, **options)


def read_options(read):
    """Capture constructor fields without copying the table or any process-local handles."""
    options = read._read_options
    return {field.name: getattr(options, field.name) for field in fields(ReadOptions)}


def close_read_source(source, primary_error=None):
    """Close a stream without replacing a failure from reading or adapting it."""
    try:
        close = getattr(source, 'close', None)
        if close is not None:
            close()
    except BaseException:
        # GeneratorExit is ordinary early cancellation, rather than a read
        # failure: an explicit close must still surface its own cleanup error.
        if primary_error is None or isinstance(primary_error, GeneratorExit):
            raise


def copy_reader(read, **changes):
    options = read_options(read)
    options.update(changes)
    return options["table"]._read.reader_type(**options)


def close_read_sources(*sources, primary_error=None):
    """Release all resources in order, keeping the first reportable failure."""
    failure = None
    for source in sources:
        try:
            close_read_source(source, primary_error)
        except BaseException as error:
            if failure is None:
                failure = error
    if failure is not None:
        raise failure


def _resolve_blob_parallelism(runtime: Optional[int]) -> int:
    if runtime is None:
        return 1
    if runtime < 1:
        raise ValueError(f"blob_parallelism must be >= 1, got {runtime}")
    return runtime
