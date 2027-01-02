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

"""Tag commands for the Paimon CLI."""

import json
import sys

from pypaimon.cli.cli_table import _open_table_catalog
from pypaimon.common.json_util import JSON


def cmd_tag_create(args):
    """Execute ``tag create``."""
    catalog, identifier = _open_table_catalog(args)
    catalog.create_tag(
        identifier,
        args.tag_name,
        snapshot_id=args.snapshot_id,
        time_retained=args.time_retained,
        ignore_if_exists=args.ignore_if_exists,
    )
    print("Tag '{}' created on table '{}'.".format(args.tag_name, identifier))


def cmd_tag_delete(args):
    """Execute ``tag delete``."""
    catalog, identifier = _open_table_catalog(args)
    catalog.delete_tag(identifier, args.tag_name)
    print("Tag '{}' deleted from table '{}'.".format(args.tag_name, identifier))


def cmd_tag_rename(args):
    """Execute ``tag rename``."""
    catalog, identifier = _open_table_catalog(args)
    catalog.rename_tag(identifier, args.tag_name, args.target_tag_name)
    print("Tag '{}' renamed to '{}' on table '{}'.".format(
        args.tag_name, args.target_tag_name, identifier))


def cmd_tag_replace(args):
    """Execute ``tag replace``."""
    catalog, identifier = _open_table_catalog(args)
    catalog.replace_tag(
        identifier,
        args.tag_name,
        snapshot_id=args.snapshot_id,
        time_retained=args.time_retained,
    )
    print("Tag '{}' replaced on table '{}'.".format(args.tag_name, identifier))


def cmd_tag_list(args):
    """Execute ``tag list``."""
    catalog, identifier = _open_table_catalog(args)
    paged = catalog.list_tags_paged(identifier, tag_name_prefix=args.prefix)
    tags = paged.elements

    # The CLI does not expose paging; warn (rather than silently truncate) if
    # the catalog returned a partial page.
    if paged.next_page_token is not None:
        print("Note: tag list may be truncated; more tags are available.",
              file=sys.stderr)

    if args.format == 'json':
        print(json.dumps(tags, ensure_ascii=False))
    elif not tags:
        print("No tags found.")
    else:
        for tag in tags:
            print(tag)


def cmd_tag_get(args):
    """Execute ``tag get``."""
    catalog, identifier = _open_table_catalog(args)
    response = catalog.get_tag(identifier, args.tag_name)

    if args.format == 'json':
        data = json.loads(response.to_json()) if hasattr(response, 'to_json') else JSON.to_dict(response)
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return

    print("Tag: {}".format(response.tag_name))
    snapshot = response.snapshot
    if snapshot is not None:
        print("  Snapshot ID: {}".format(snapshot.id))
        print("  Schema ID: {}".format(snapshot.schema_id))
        print("  Record Count: {}".format(snapshot.total_record_count))
    # create_time / time_retained are surfaced only when present (populated for
    # tags created with a retention).
    if response.tag_create_time is not None:
        print("  Create Time: {}".format(response.tag_create_time))
    if response.tag_time_retained is not None:
        print("  Time Retained: {}".format(response.tag_time_retained))


def add_tag_subcommands(subparsers):
    """Register the top-level ``tag <command>`` subcommands."""
    tag_parser = subparsers.add_parser(
        'tag', help='Tag operations on a table')
    tag_subparsers = tag_parser.add_subparsers(
        dest='tag_command', help='Tag commands')

    # tag create
    create_parser = tag_subparsers.add_parser(
        'create', help='Create a tag on a table')
    create_parser.add_argument(
        'table', help='Table identifier in format: database.table')
    create_parser.add_argument('tag_name', help='Name of the tag to create')
    create_parser.add_argument(
        '--snapshot-id', '-s', type=int, default=None,
        help='Snapshot id to tag (default: the latest snapshot)')
    create_parser.add_argument(
        '--ignore-if-exists', '-i', action='store_true',
        help='Do not error if the tag already exists')
    create_parser.add_argument(
        '--time-retained', '-r', default=None,
        help='Retention for the new tag, for example 1d or 12h')
    create_parser.set_defaults(func=cmd_tag_create)

    # tag list
    list_parser = tag_subparsers.add_parser(
        'list', help='List tags of a table')
    list_parser.add_argument(
        'table', help='Table identifier in format: database.table')
    list_parser.add_argument(
        '--prefix', '-p', default=None,
        help='Only list tags whose name starts with this prefix')
    list_parser.add_argument(
        '--format', '-f', choices=['table', 'json'], default='table',
        help='Output format: table (default) or json')
    list_parser.set_defaults(func=cmd_tag_list)

    # tag get
    get_parser = tag_subparsers.add_parser(
        'get', help='Show details of a tag')
    get_parser.add_argument(
        'table', help='Table identifier in format: database.table')
    get_parser.add_argument('tag_name', help='Name of the tag')
    get_parser.add_argument(
        '--format', '-f', choices=['table', 'json'], default='table',
        help='Output format: table (default) or json')
    get_parser.set_defaults(func=cmd_tag_get)

    # tag delete
    delete_parser = tag_subparsers.add_parser(
        'delete', help='Delete a tag from a table')
    delete_parser.add_argument(
        'table', help='Table identifier in format: database.table')
    delete_parser.add_argument('tag_name', help='Name of the tag to delete')
    delete_parser.set_defaults(func=cmd_tag_delete)

    # tag rename
    rename_parser = tag_subparsers.add_parser(
        'rename', help='Rename a tag')
    rename_parser.add_argument(
        'table', help='Table identifier in format: database.table')
    rename_parser.add_argument('tag_name', help='Current tag name')
    rename_parser.add_argument('target_tag_name', help='New tag name')
    rename_parser.set_defaults(func=cmd_tag_rename)

    # tag replace
    replace_parser = tag_subparsers.add_parser(
        'replace', help='Point an existing tag at a snapshot')
    replace_parser.add_argument(
        'table', help='Table identifier in format: database.table')
    replace_parser.add_argument('tag_name', help='Name of the tag to replace')
    replace_parser.add_argument(
        '--snapshot-id', '-s', type=int, default=None,
        help='Snapshot id to point at (default: the latest snapshot)')
    replace_parser.add_argument(
        '--time-retained', '-r', default=None,
        help='Retention for the replaced tag, for example 1d or 12h')
    replace_parser.set_defaults(func=cmd_tag_replace)
