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

"""Arrow inputs shared by MERGE callbacks and distributed updates."""

from typing import Sequence

import pyarrow as pa


def build_update_schema(target_pa_schema: pa.Schema, update_cols: Sequence[str], row_id_name: str) -> pa.Schema:
    from pypaimon.execution.common.merge_arrow import build_update_schema as build
    return build(target_pa_schema, update_cols, row_id_name)


def build_delete_schema(row_id_name: str) -> pa.Schema:
    from pypaimon.execution.common.merge_arrow import build_delete_schema as build
    return build(row_id_name)


def restore_join_keys(batch: pa.Table, on_pairs):
    from pypaimon.execution.common.merge_arrow import restore_join_keys as restore
    return restore(batch, on_pairs)


def _merge_callable_input(batch: pa.Table, on_pairs):
    from pypaimon.execution.common.merge_arrow import _merge_callable_input as prepare
    return prepare(batch, on_pairs)
