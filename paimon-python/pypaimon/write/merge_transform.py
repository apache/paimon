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

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pypaimon.execution.common.merge_arrow import (
        _merge_callable_input, build_delete_schema, build_update_schema, restore_join_keys,
    )

__all__ = ['build_delete_schema', 'build_update_schema', 'restore_join_keys', '_merge_callable_input']


def __getattr__(name):
    if name in __all__:
        from pypaimon.execution.common import merge_arrow
        return getattr(merge_arrow, name)
    raise AttributeError(name)
