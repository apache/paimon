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

from typing import Optional

from pypaimon.execution.python.table.row.key_value import KeyValue


class ReducerMergeFunctionWrapper:
    """Same as Java ``ReducerMergeFunctionWrapper``: a key with a single
    record returns that record unchanged, and the wrapped merge function
    only runs once a second record arrives. A lone DELETE / UPDATE_BEFORE
    therefore keeps its row kind instead of becoming an INSERT.
    """

    def __init__(self, merge_function):
        self.merge_function = merge_function
        self._initial_kv: Optional[KeyValue] = None
        self._initialized = False

    def reset(self) -> None:
        self.merge_function.reset()
        self._initial_kv = None
        self._initialized = False

    def add(self, kv: KeyValue) -> None:
        if self._initial_kv is None:
            # Callers reuse the KeyValue they pass in.
            self._initial_kv = kv.copy()
            return
        if not self._initialized:
            self.merge_function.add(self._initial_kv)
            self._initialized = True
        self.merge_function.add(kv)

    def get_result(self) -> Optional[KeyValue]:
        if self._initialized:
            return self.merge_function.get_result()
        return self._initial_kv
