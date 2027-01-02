/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

const assert = require('node:assert/strict');
const test = require('node:test');
const {convertMarkdown} = require('./sync-rust-docs');

test('extracts the heading after the license and routes edits upstream', () => {
  const source = '<!-- license -->\r\n\r\n# Creating a Release\r\n';
  const page = convertMarkdown(source, 'release/creating-a-release.md');
  assert.ok(page.startsWith('---\ntitle: "Creating a Release"\n'));
  assert.ok(page.includes('custom_edit_url: https://github.com/apache/paimon-rust/edit/main/docs/src/release/creating-a-release.md'));
  assert.ok(page.endsWith('<!-- license -->\n\n# Creating a Release\n'));
});

test('converts titled and nested MkDocs admonitions without changing surrounding text', () => {
  const page = convertMarkdown([
    '# Example',
    '!!! warning "Schema"',
    '',
    '    First line',
    '    Second line',
    '',
    '1. Publish',
    '',
    '    !!! note',
    '        Keep the key.',
    '',
    '2. Verify',
  ].join('\n'), 'example.md');
  assert.ok(page.includes(':::warning Schema\nFirst line\nSecond line\n:::\n\n1. Publish'));
  assert.ok(page.endsWith('    :::note\n    Keep the key.\n    :::\n\n2. Verify'));
});

test('uses the current site version and the Docusaurus SQL anchor', () => {
  const page = convertMarkdown(
    '# Example\n[Go](https://paimon.apache.org/docs/rust/go-binding/)\n',
    'release/guide.md',
  );
  assert.ok(page.includes('[Go](../go-binding.md)'));
  const sql = convertMarkdown('# SQL\n[DDL](#drop-temporary-table-drop-temporary-view)', 'sql.md');
  assert.ok(sql.includes('[DDL](#drop-temporary-table--drop-temporary-view)'));
});
