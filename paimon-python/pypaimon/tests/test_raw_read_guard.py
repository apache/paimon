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

"""Unit tests for ``raw_read_allowed``.

The raw reader neither reads ``_VALUE_KIND`` nor drops delete rows, so a
split whose files do not report a delete-row count must go through the
merge reader. Mirrors Java's
``PrimaryKeyTableRawFileSplitReadProvider#match``, which applies to every
primary-key table regardless of ``merge-engine``.
"""

import unittest
from types import SimpleNamespace

from pypaimon.execution.python.read.merge_engine_support import raw_read_allowed


def _split(raw_convertible, delete_row_counts):
    return SimpleNamespace(
        raw_convertible=raw_convertible,
        files=[SimpleNamespace(delete_row_count=count) for count in delete_row_counts],
    )


class RawReadAllowedTest(unittest.TestCase):

    def test_non_raw_convertible_split_is_never_raw(self):
        self.assertFalse(raw_read_allowed(_split(False, [0])))

    def test_missing_count_falls_back_to_merge_without_option(self):
        # ``_without_delete_row`` treats a missing count as "no delete rows"
        # to stay compatible with legacy manifests, so the raw path would
        # return deleted rows for any merge engine. Java's provider likewise
        # refuses raw reads whenever a file does not report its count.
        self.assertFalse(raw_read_allowed(_split(True, [None])))

    def test_known_zero_count_is_raw_without_option(self):
        # The guard must not cost the raw path for ordinary files.
        self.assertTrue(raw_read_allowed(_split(True, [0, 0])))

    def test_option_enabled_with_missing_count_falls_back_to_merge(self):
        self.assertFalse(raw_read_allowed(_split(True, [0, None])))


if __name__ == '__main__':
    unittest.main()
