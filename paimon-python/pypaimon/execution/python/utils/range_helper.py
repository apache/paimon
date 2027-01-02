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

"""Group row ID ranges for Python planning and commit checks."""


class RangeHelper:
    def __init__(self, range_function):
        self._range_function = range_function

    def are_all_ranges_same(self, items):
        if not items:
            return True
        first = self._range_function(items[0])
        return first is not None and all(
            item is not None and self._range_function(item) == first for item in items[1:])

    def merge_overlapping_ranges(self, items):
        """Order groups by row ID and preserve input order within each group."""
        spans = []
        for index, item in enumerate(items):
            span = self._range_function(item)
            if span is not None:
                spans.append((span.from_, span.to, index, item))

        groups = []
        last = None
        spans.sort()
        for start, end, index, item in spans:
            if last is None or start > last:
                groups.append([])
                last = end
            else:
                last = max(last, end)
            groups[-1].append((index, item))
        return [[item for _, item in sorted(group)] for group in groups]
