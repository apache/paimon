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
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {syncRustDocs} = require('./sync-rust-docs');

test('edit links point to the repository that owns the page', () => {
  const {editUrl} = require('../docusaurus.config').presets[0][1].docs;
  for (const section of ['rust', 'pypaimon']) {
    assert.equal(editUrl({docPath: `${section}/nested/guide.mdx`}),
      `https://github.com/apache/paimon-rust/edit/main/docs/${section}/pages/nested/guide.mdx`);
  }
  assert.equal(editUrl({docPath: 'program-api/rust-api.md'}),
    'https://github.com/apache/paimon/edit/master/docs/docs/program-api/rust-api.md');
});

test('imports both Docusaurus sections without rewriting Markdown or MDX', t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'paimon-docs-'));
  t.after(() => fs.rmSync(dir, {recursive: true, force: true}));
  const source = path.join(dir, 'source');
  const site = path.join(dir, 'site');
  const write = (name, contents) => {
    const file = path.join(source, name);
    fs.mkdirSync(path.dirname(file), {recursive: true});
    fs.writeFileSync(file, contents);
  };
  const read = name => fs.readFileSync(path.join(site, name), 'utf8');
  const mdx = '---\ntitle: Reading\n---\n\nimport Tabs from "@theme/Tabs";\n\n<Tabs />\n';
  const rust = '---\ntitle: Rust\n---\n\n:::note\nRead this first.\n:::\n';
  write('rust/pages/index.md', rust);
  write('rust/pages/release/img/diagram.png', 'diagram');
  write('rust/sidebar.json', '{"items":["rust/index"]}');
  write('pypaimon/pages/index.md', '# PyPaimon\n');
  write('pypaimon/pages/reading.mdx', mdx);
  write('pypaimon/sidebar.json', '{"items":["pypaimon/reading"]}');
  write('static/img/pypaimon/overview.svg', '<svg/>');
  write('static/img/lerobot-data-model.svg', '<svg id="lerobot"/>');

  syncRustDocs(source, site);
  assert.equal(read('docs/rust/index.md'), rust);
  assert.equal(read('docs/rust/sidebar.json'), '{"items":["rust/index"]}');
  assert.equal(read('docs/rust/release/img/diagram.png'), 'diagram');
  assert.equal(read('docs/pypaimon/reading.mdx'), mdx);
  assert.equal(read('docs/pypaimon/sidebar.json'), '{"items":["pypaimon/reading"]}');
  assert.equal(read('static/img/pypaimon/overview.svg'), '<svg/>');
  assert.equal(read('static/img/lerobot-data-model.svg'), '<svg id="lerobot"/>');

  fs.unlinkSync(path.join(source, 'pypaimon/pages/reading.mdx'));
  write('pypaimon/sidebar.json', '{"items":["pypaimon/index"]}');
  syncRustDocs(source, site);
  assert.ok(!fs.existsSync(path.join(site, 'docs/pypaimon/reading.mdx')));

  fs.unlinkSync(path.join(site, 'docs/pypaimon/.generated'));
  assert.throws(() => syncRustDocs(source, site), /Refusing to replace/);
  assert.equal(read('docs/pypaimon/index.md'), '# PyPaimon\n');
});
