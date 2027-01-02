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

const {execFileSync} = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');

// Keep versioned documentation reproducible when the website rebuilds old branches.
const revision = 'fa0fdc8f7aa339bf679e4456147d64e7e3961459';
const root = path.resolve(__dirname, '..');
const destination = path.join(root, 'docs/rust');

function rustSource() {
  if (process.env.PAIMON_RUST_DIR) {
    return path.resolve(process.env.PAIMON_RUST_DIR, 'docs/src');
  }

  const cache = path.join(root, 'node_modules/.cache/paimon-rust');
  const source = path.join(cache, revision);
  if (!fs.existsSync(source)) {
    fs.mkdirSync(cache, {recursive: true});
    const tmp = fs.mkdtempSync(path.join(cache, 'fetch-'));
    const git = (...args) => execFileSync('git', args, {cwd: tmp, stdio: 'inherit'});
    try {
      git('init', '--quiet');
      git('remote', 'add', 'origin', 'https://github.com/apache/paimon-rust.git');
      git('fetch', '--quiet', '--depth=1', '--no-tags', '--filter=blob:none', 'origin', revision);
      git('checkout', '--quiet', 'FETCH_HEAD', '--', 'docs/src');
      fs.renameSync(path.join(tmp, 'docs/src'), source);
    } finally {
      fs.rmSync(tmp, {recursive: true, force: true});
    }
  }
  return source;
}

// The leading ASF license comment would otherwise become the page description.
const descriptions = {
  'index.md': 'Explore Apache Paimon Rust, its storage backends, catalogs, and DataFusion integration.',
  'getting-started.md': 'Install the Rust crate, configure storage, and read and write Paimon tables.',
  'architecture.md': 'Learn how the Paimon Rust workspace organizes table operations, storage, and DataFusion.',
  'incremental-reading.md': 'Read a range of snapshots or compare snapshots in a batch job.',
  'streaming-reading.md': 'Read changes continuously and resume a stream from a checkpoint.',
  'compaction.md': 'Compact append and primary key tables and maintain indexes with Paimon Rust.',
  'sql.md': 'Query and manage Paimon tables with DataFusion SQL.',
  'benchmark.md': 'Review the TPC-DS SF100 read benchmark, methodology, and results for Paimon Rust.',
  'c-binding.md': 'Use the Paimon C API and exchange Arrow data with Rust.',
  'go-binding.md': 'Read and write Paimon tables from Go using the Rust library.',
  'python-binding.md': 'Use the native pypaimon_rust APIs for tables, SQL, and Python UDFs.',
  'contributing.md': 'Set up a development environment and run the Paimon Rust tests.',
  'releases.md': 'Find Paimon Rust releases, download artifacts, and review changes.',
  'release/creating-a-release.md': 'Prepare a Paimon Rust release candidate, run a vote, and publish an approved release.',
  'release/verifying-a-release-candidate.md': 'Verify the signatures, sources, and builds of a Paimon Rust release candidate.',
};

function convertMarkdown(markdown, file) {
  markdown = markdown.replace(/\r\n/g, '\n');
  const title = markdown.match(/^# (.+)$/m)?.[1];
  if (!title) throw new Error(`Missing page title in ${file}`);
  const frontMatter = [
    '---',
    `title: ${JSON.stringify(title)}`,
    `description: ${JSON.stringify(descriptions[file] || title)}`,
    `custom_edit_url: https://github.com/apache/paimon-rust/edit/main/docs/src/${file}`,
    '---',
    '',
  ].join('\n');

  // MkDocs collapses the spaces around the slash in this SQL heading.
  markdown = markdown.replaceAll(
    '](#drop-temporary-table-drop-temporary-view)',
    '](#drop-temporary-table--drop-temporary-view)',
  );
  markdown = markdown.replace(/\]\(https:\/\/paimon\.apache\.org\/docs\/rust\/([\w-]+)\/\)/g,
    (_, page) => `](${path.posix.relative(path.posix.dirname(file), page)}.md)`);

  // MkDocs indents the content of an admonition one level below its title.
  return frontMatter + markdown.replace(
    /^( *)!!! (note|warning)(?: "([^"]+)")?\n\n?((?:\1    [^\n]+(?:\n|$))+)/gm,
    (_, indent, type, title, body) => {
      const content = body.trimEnd().split('\n').map(line => line.slice(4)).join('\n');
      return `${indent}:::${type}${title ? ' ' + title : ''}\n${content}\n${indent}:::\n`;
    },
  );
}

function syncRustDocs() {
  const source = rustSource();
  if (!fs.existsSync(path.join(source, 'index.md'))) {
    throw new Error(`Missing Paimon Rust documentation in ${source}`);
  }
  if (fs.existsSync(destination) && !fs.existsSync(path.join(destination, '.generated'))) {
    throw new Error(`Refusing to replace a non-generated directory at ${destination}`);
  }
  fs.rmSync(destination, {recursive: true, force: true});
  fs.mkdirSync(destination);
  fs.writeFileSync(path.join(destination, '.generated'), 'Generated by scripts/sync-rust-docs.js\n');
  for (const file of fs.readdirSync(source, {recursive: true})) {
    const input = path.join(source, file);
    if (!fs.lstatSync(input).isFile()) continue;
    const output = path.join(destination, file);
    fs.mkdirSync(path.dirname(output), {recursive: true});
    if (file.endsWith('.md')) {
      const relative = file.split(path.sep).join('/');
      fs.writeFileSync(output, convertMarkdown(fs.readFileSync(input, 'utf8'), relative));
    } else if (/\.(png|svg|jpe?g|webp|gif)$/i.test(file)) {
      fs.copyFileSync(input, output);
    }
  }
}

if (require.main === module) syncRustDocs();

module.exports = {convertMarkdown};
