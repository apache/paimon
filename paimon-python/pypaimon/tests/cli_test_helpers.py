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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Shared helpers for PyPaimon CLI tests."""

from unittest.mock import patch


INVALID_TABLE_IDENTIFIERS = (
    'nodot',
    '.t',
    'db.',
    ' .t',
    'db. ',
    'db.t.extra',
    'db. $snapshots',
    'db.$snapshots',
    'db.t$',
    'db.t$branch_',
    'db.t$ ',
    'db.t$branch_ ',
    'db.` `',
    'db.``',
    '` `.t',
    '``.t',
    'db.`unclosed',
    '`a`.`b`.`c`',
    'db.`a`.',
)


def assert_invalid_table_identifiers(test_case, run_cli, commands):
    """Verify CLI commands reject malformed identifiers before opening a catalog."""
    with patch('pypaimon.CatalogFactory.create',
               side_effect=AssertionError('catalog opened')):
        for make_args in commands:
            for ident in INVALID_TABLE_IDENTIFIERS:
                argv = make_args(ident)
                with test_case.subTest(argv=argv):
                    out, err, code = run_cli(*argv)
                    test_case.assertEqual(('', 1), (out, code))
                    test_case.assertIn('Invalid table identifier', err)
                    test_case.assertIn("Expected format: 'database.table'", err)
                    test_case.assertIn(ident, err)
