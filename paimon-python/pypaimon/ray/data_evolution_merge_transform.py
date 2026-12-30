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

"""Public MERGE helpers shared by local callers and Ray."""

from pypaimon.write.merge_transform import (
    LiteralValue, OnSpec, SetSpec, SourceColumnRef, TargetColumnRef, WhenMatched,
    WhenNotMatched, _NormalizedClause, _merge_callable_input, build_delete_schema,
    build_update_schema, cast_to_schema, lit, source_col, target_col,
    vectorized_delete_transform, vectorized_insert_transform, vectorized_matched_transform,
)

__all__ = [
    'LiteralValue', 'OnSpec', 'SetSpec', 'SourceColumnRef', 'TargetColumnRef',
    'WhenMatched', 'WhenNotMatched', '_NormalizedClause', 'lit', 'source_col', 'target_col',
    'vectorized_matched_transform', 'vectorized_delete_transform', 'vectorized_insert_transform',
    'build_delete_schema', 'build_update_schema', 'cast_to_schema', '_merge_callable_input',
]


def _resolve_spec_array(*args, **kwargs):
    from pypaimon.execution.python.write.merge_assignment import _resolve_spec_array as resolve
    return resolve(*args, **kwargs)
