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

"""Schema and read-view construction shared by Python and native tables."""

from typing import List, Optional, Set

from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH, Identifier, UNKNOWN_DATABASE
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.table import Table, TableOptions


def initialize(table, file_io: FileIO, identifier: Identifier, table_path: str,
               table_schema: TableSchema, catalog_environment: Optional[CatalogEnvironment], *, native: bool):
    table.file_io = file_io
    table.identifier = identifier
    table.table_path = table_path
    table.catalog_environment = catalog_environment or CatalogEnvironment.empty()

    set_schema(table, table_schema, native=native)
    table.schema_manager = SchemaManager(file_io, table_path, branch=table.current_branch())


def set_schema(table, table_schema: TableSchema, *, native: bool):
    table.table_schema = table_schema
    table.fields = table_schema.fields
    table.field_names = [field.name for field in table_schema.fields]
    table.field_dict = {field.name: field for field in table.fields}
    table.primary_keys = table_schema.primary_keys
    table.primary_keys_fields = [table.field_dict[name] for name in table.primary_keys]
    table.partition_keys = table_schema.partition_keys
    table.partition_keys_fields = [table.field_dict[name] for name in table.partition_keys]
    table.trimmed_primary_keys = [pk for pk in table.primary_keys if pk not in table.partition_keys]
    table.trimmed_primary_keys_fields = [table.field_dict[name] for name in table.trimmed_primary_keys]

    table.options = TableOptions(Options(table_schema.options), native_execution=native)
    table.cross_partition_update = table.table_schema.cross_partition_update()
    table.is_primary_key_table = bool(table.primary_keys)
    table.total_buckets = table.options.bucket()


def path_identifier(table_path: str) -> Identifier:
    parent, _, name = table_path.rpartition("/")
    directory = parent.rsplit("/", 1)[-1]
    database = directory[:-3] if directory.endswith(".db") else UNKNOWN_DATABASE
    # A directory component is a literal table name, even if it contains '$branch_'.
    return Identifier(database, name, branch=DEFAULT_MAIN_BRANCH)


def path_factory(table) -> 'FileStorePathFactory':
    from pypaimon.utils.file_store_path_factory import FileStorePathFactory

    # Get external paths
    external_paths = table._create_external_paths()

    # Get format identifier
    format_identifier = table.options.file_format()

    file_compression = table.options.file_compression()

    return FileStorePathFactory(
        root=str(table.table_path),
        partition_keys=table.partition_keys,
        partition_types=[field.type for field in table.partition_keys_fields],
        default_part_value=table.options.options.get(
            CoreOptions.PARTITION_DEFAULT_NAME, "__DEFAULT_PARTITION__"),
        format_identifier=format_identifier,
        data_file_prefix="data-",
        changelog_file_prefix="changelog-",
        legacy_partition_name=table.options.options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME),
        file_suffix_include_compression=False,
        file_compression=file_compression,
        data_file_path_directory=table.options.data_file_path_directory(),
        external_paths=external_paths,
        external_path_strategy=table.options.data_file_external_paths_strategy(),
        external_path_weights=table.options.data_file_external_paths_weights(),
        index_file_in_data_file_dir=table.options.index_file_in_data_file_dir(),
        global_index_external_paths=table.options.global_index_external_paths(),
    )


def external_paths(table) -> List[str]:
    from urllib.parse import urlparse

    from pypaimon.common.options.core_options import ExternalPathStrategy

    external_paths_str = table.options.data_file_external_paths()
    if not external_paths_str:
        return []

    strategy = table.options.data_file_external_paths_strategy()
    if strategy == ExternalPathStrategy.NONE:
        return []

    specific_fs = table.options.data_file_external_paths_specific_fs()

    paths = []
    for path_string in external_paths_str:
        if not path_string:
            continue

        # Parse and validate path
        parsed = urlparse(path_string)
        scheme = parsed.scheme
        if not scheme:
            raise ValueError(
                f"External path must have a scheme (e.g., oss://, s3://, file://): {path_string}"
            )

        # Filter by specific filesystem if strategy is specific-fs
        if strategy == ExternalPathStrategy.SPECIFIC_FS:
            if not specific_fs:
                raise ValueError(
                    f"data-file.external-paths.specific-fs must be set when "
                    f"strategy is {ExternalPathStrategy.SPECIFIC_FS}"
                )
            if scheme.lower() != specific_fs.lower():
                continue  # Skip paths that don't match the specific filesystem

        paths.append(path_string)

    if not paths:
        raise ValueError("No valid external paths found after filtering")

    return paths


def copy_table(table, options: dict) -> Table:
    view = _copy(table, options, resolve_time_travel=True)
    if view.identifier == table.identifier:
        return view

    from pypaimon.snapshot.time_travel_util import SCAN_KEYS
    if any(key in view.table_schema.options for key in SCAN_KEYS):
        return view

    env = view.catalog_environment
    if env.rest_table_response is not None:
        from pypaimon.api.api_response import ErrorResponse
        from pypaimon.catalog.catalog_exception import TableNotExistException

        loader = env.catalog_loader
        if loader is None:
            from pypaimon.catalog.rest.rest_catalog_loader import RESTCatalogLoader
            loader = RESTCatalogLoader(env.catalog_context())
        try:
            schema = loader.load().load_table_metadata(view.identifier).schema
        except TableNotExistException as exc:
            if getattr(exc.__cause__, 'resource_type', None) != ErrorResponse.RESOURCE_TYPE_BRANCH:
                raise
            # The copy can carry a branch identifier before that branch exists.
            return view
        location = schema.options.get(CoreOptions.PATH.key())
        if location != view.table_path:
            from pypaimon.common.file_io import _is_local_path
            from pypaimon.filesystem.local_file_io import LocalFileIO

            if not (location and _is_local_path(location) and _is_local_path(view.table_path)
                    and LocalFileIO._to_file(location) == LocalFileIO._to_file(view.table_path)):
                raise ValueError("REST resolved a different table location. Reopen the table.")
    else:
        schema = view.metadata_reader().latest_schema()
        if schema is None:
            return view

    # Refresh the schema while retaining the copy's FileIO and catalog binding.
    target = type(table)(view.file_io, view.identifier, view.table_path, schema, env)
    return _copy(target, view._applied_dynamic_options, resolve_time_travel=True)


def copy_without_time_travel(table, options: dict) -> Table:
    """Copy this table while preserving its already resolved schema."""
    return _copy(table, options, resolve_time_travel=False)


def copy_with_latest_schema(table) -> Table:
    """Refresh the write schema without changing the branch or effective options."""
    schema = table.metadata_reader().latest_schema()
    if schema is None:
        raise RuntimeError('Cannot load the current schema for table %s' % table.full_name())
    if schema.id == table.table_schema.id:
        return table
    options = _exclude_current_schema_field_options(
        schema, table.options.options, set(getattr(table, '_applied_dynamic_options', {})))
    view = table._with_schema(schema.copy(new_options=options))
    if table.is_snapshot_pinned():
        table._copy_read_state(view)
    return view


def with_schema(table, schema: TableSchema) -> Table:
    view = type(table)(table.file_io, table.identifier, table.location(), schema, table.catalog_environment)
    view._applied_dynamic_options = dict(getattr(table, '_applied_dynamic_options', {}))
    return view


def with_snapshot_schema(table, snapshot, *, use_snapshot_layout: bool) -> Table:
    dynamic_options = getattr(table, '_applied_dynamic_options', {})
    layout_keys = {'partition.default-name', 'partition.legacy-name', 'data-file.path-directory'}
    if (snapshot.schema_id == table.table_schema.id
            and (not use_snapshot_layout or layout_keys.isdisjoint(dynamic_options))):
        return table
    if snapshot.schema_id is None:
        raise ValueError(f"Snapshot {snapshot.id} does not contain a schema ID.")

    schema = table.metadata_reader().schema(snapshot.schema_id)
    if schema is None:
        raise ValueError(f"Schema {snapshot.schema_id} not found for snapshot {snapshot.id}.")
    options = _exclude_current_schema_field_options(schema, table.options.options, set(dynamic_options))
    if use_snapshot_layout:
        for key in layout_keys:
            if key in schema.options:
                options[key] = schema.options[key]
            else:
                options.pop(key, None)
    return table._with_schema(schema.copy(new_options=options))


def pin_read_view(table) -> Table:
    """Capture the selected snapshot while preserving schema-only ALTERs and pinned views."""
    from pypaimon.snapshot.time_travel_util import SCAN_KEYS
    snapshot = table.resolve_snapshot()
    view = table
    if (snapshot is not None and not table.is_snapshot_pinned()
            and (any(key in table.table_schema.options for key in SCAN_KEYS)
                 or snapshot.schema_id is None or snapshot.schema_id > table.table_schema.id)):
        view = table._with_snapshot_schema(snapshot, use_snapshot_layout=False)
    return view.copy_with_snapshot(snapshot)


def _copy(table, options: dict, resolve_time_travel: bool) -> Table:
    type_key = CoreOptions.TYPE.key()
    if type_key in options and options[type_key] != table.options.type():
        raise ValueError("Cannot change table type dynamically")
    query_auth_key = CoreOptions.QUERY_AUTH_ENABLED.key()
    if query_auth_key in options and CoreOptions.from_dict(table.table_schema.options).query_auth_enabled:
        try:
            enabled = CoreOptions.from_dict(options).query_auth_enabled
        except ValueError:
            enabled = False
        if not enabled:
            raise ValueError(f"Option '{query_auth_key}' is not allowed to be disabled dynamically")
    video_key = CoreOptions.VIDEO_FRAME_FIELD.key()
    if video_key in options and options[video_key] != table.table_schema.options.get(video_key):
        raise ValueError("Cannot change immutable option " + video_key)
    directory_key = CoreOptions.DATA_FILE_PATH_DIRECTORY.key()
    if directory_key in options and options[directory_key] != table.options.data_file_path_directory():
        raise ValueError('Cannot change immutable option ' + directory_key)
    if CoreOptions.BUCKET.key() in options and int(options.get(CoreOptions.BUCKET.key())) != table.options.bucket():
        raise ValueError("Cannot change bucket number")
    # Every reader and writer must agree on it, otherwise -D records written by one job make
    # the merge of the others fail. Mirrors Java AbstractFileStoreTable#checkImmutability.
    remove_key = "partial-update.remove-record-on-delete"
    if remove_key in options and _parse_boolean(options[remove_key]) != _parse_boolean(
            table.table_schema.options.get(remove_key)):
        raise ValueError(
            f"Option '{remove_key}' cannot be changed by dynamic options, please use ALTER TABLE instead.")
    new_options = CoreOptions.copy(table.options).options.to_map()
    for k, v in options.items():
        if v is None:
            new_options.pop(k, None)
        else:
            new_options[k] = v

    new_table_schema = table.table_schema.copy(new_options=new_options)

    # Cumulative copy() overrides (removals kept as None) vs the on-disk schema.
    applied_options = {**getattr(table, '_applied_dynamic_options', {}), **options}

    from pypaimon.snapshot.time_travel_util import SCAN_KEYS
    preserve_snapshot = hasattr(table, "_read_snapshot") and not any(
        key in options for key in SCAN_KEYS + CoreOptions.INCREMENTAL_SCAN_KEYS + [
            CoreOptions.SCAN_MODE.key(), CoreOptions.BRANCH.key()])

    # Re-encode the branch into the identifier when the option changes, so
    # current_branch() and any catalog-routed snapshot commit see the
    # branched object name without an extra side channel.
    new_identifier = table.identifier
    catalog_env = table.catalog_environment
    branch_key = CoreOptions.BRANCH.key()
    if branch_key in options:
        new_branch = options[branch_key]
        new_identifier = Identifier.create(
            table.identifier.get_database_name(),
            table.identifier.get_table_name(),
            branch=new_branch,
        )
        catalog_env = table.catalog_environment.copy(new_identifier)

    new_table = type(table)(table.file_io, new_identifier, table.table_path,
                            new_table_schema, catalog_env)
    if resolve_time_travel and not preserve_snapshot and any(key in new_options for key in SCAN_KEYS):
        # Resolve snapshots, tags and schemas in the target branch.
        time_travel_schema = _try_time_travel(new_table, Options(new_options), set(applied_options))
        if time_travel_schema is not None:
            new_table = type(table)(table.file_io, new_identifier, table.table_path,
                                    time_travel_schema, catalog_env)

    new_table._applied_dynamic_options = applied_options
    if preserve_snapshot:
        table._copy_read_state(new_table)
    return new_table


def _try_time_travel(table, options: Options, dynamic_option_keys: Set[str]) -> Optional[TableSchema]:
    """
    Try to resolve time travel options and return the corresponding schema.

    Supports the following time travel options:
    - scan.tag-name: Travel to a specific tag
    - scan.snapshot-id: Travel to a specific snapshot id

    Returns:
        The TableSchema at the time travel point, or None if no time travel option is set.
    """

    try:
        snapshot = table._travel_to_snapshot(options)
        if snapshot is None:
            return None
        historical_schema = table.metadata_reader().schema(snapshot.schema_id)
        return historical_schema.copy(new_options=_exclude_current_schema_field_options(
            historical_schema, options, dynamic_option_keys))
    except Exception:
        return None


def _exclude_current_schema_field_options(
        historical_schema: TableSchema, options: Options, dynamic_option_keys: Set[str]) -> dict:
    # Keep scan and runtime options, but restore column declarations to match historical fields.
    historical_options = dict(options.to_map())
    # Bind merge semantics to the same schema as the columns. A renamed
    # sequence field can otherwise silently refer to a newly added column.
    merge_keys = {'bucket', 'bucket-key', 'merge-engine', 'sequence.field', 'sequence.field.sort-order',
                  'ignore-delete', 'changelog-producer', 'deletion-vectors.enabled',
                  'deletion-vectors.merge-on-read'}
    prefixes = ('fields.', 'aggregation.', 'partial-update.', 'deduplicate.', 'first-row.')
    merge_keys.update(key for key in historical_options.keys() | historical_schema.options.keys()
                      if key.startswith(prefixes))
    for key in merge_keys - dynamic_option_keys:
        if key in historical_schema.options:
            historical_options[key] = historical_schema.options[key]
        else:
            historical_options.pop(key, None)
    for keys in (
            (CoreOptions.VECTOR_FIELD.key(),),
            (CoreOptions.BLOB_FIELD.key(),),
            (CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), 'blob.stored-descriptor-fields'),
            (CoreOptions.BLOB_VIEW_FIELD.key(),),
            (CoreOptions.VIDEO_FRAME_FIELD.key(),)):
        if any(key in dynamic_option_keys for key in keys):
            # Preserve explicit overrides and removals, including those from earlier copies.
            continue
        for key in keys:
            if key in historical_schema.options:
                historical_options[key] = historical_schema.options[key]
            else:
                historical_options.pop(key, None)
    return historical_options


def _parse_boolean(value) -> bool:
    # Same as Java Boolean.parseBoolean, unset means false.
    return value is not None and str(value).lower() == "true"
