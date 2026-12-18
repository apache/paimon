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

import os
import threading
from collections import OrderedDict
from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional, Tuple
from urllib.parse import urlparse

from pypaimon.common.file_io import FileIO
from pypaimon.common.options.config import OssOptions


_HDFS_SCHEMES = {'hdfs', 'viewfs'}


def _hdfs_location(file_io: FileIO, file_path: str) -> Optional[Tuple[str, str, str]]:
    """Identify HDFS paths and keep their footer cache separate from local files."""
    parsed = urlparse(file_path)
    if parsed.scheme:
        if parsed.scheme in _HDFS_SCHEMES:
            return parsed.scheme, parsed.netloc, parsed.path
        return None

    from pypaimon.filesystem.caching_file_io import CachingFileIO
    from pypaimon.filesystem.hdfs_native_file_io import HdfsNativeFileIO

    if hasattr(file_io, 'file_io'):
        file_io = file_io.file_io()
    while isinstance(file_io, CachingFileIO):
        file_io = file_io._delegate
    if isinstance(file_io, HdfsNativeFileIO):
        return file_io._scheme, file_io._netloc or '', file_path
    return None


def to_vortex_specified(file_io: FileIO, file_path: str,
                        operation: str = "read") -> Tuple[str, Optional[Dict[str, str]]]:
    """Convert path and extract storage options for Vortex store.from_url().

    Returns (url, store_kwargs) where store_kwargs can be passed as
    keyword arguments to ``vortex.store.from_url(url, **store_kwargs)``.
    For local paths store_kwargs is None.
    """
    if hasattr(file_io, 'file_io'):
        file_io = file_io.file_io()
    file_io = file_io.for_path(file_path, operation)

    if hasattr(file_io, 'get_merged_properties'):
        properties = file_io.get_merged_properties()
    else:
        properties = file_io.properties if hasattr(file_io, 'properties') and file_io.properties else None

    scheme, _, _ = file_io.parse_location(file_path)
    file_path_for_vortex = file_io.to_filesystem_path(file_path)

    store_kwargs = None

    if scheme in {'file', None} or not scheme:
        if not os.path.isabs(file_path_for_vortex):
            file_path_for_vortex = os.path.abspath(file_path_for_vortex)
        return file_path_for_vortex, None

    # For remote schemes, keep the original URI so vortex can parse it
    file_path_for_vortex = file_path

    if scheme == 'oss' and properties:
        parsed = urlparse(file_path)
        bucket = parsed.netloc

        store_kwargs = {
            'endpoint': f"https://{bucket}.{properties.get(OssOptions.OSS_ENDPOINT)}",
            'access_key_id': properties.get(OssOptions.OSS_ACCESS_KEY_ID),
            'secret_access_key': properties.get(OssOptions.OSS_ACCESS_KEY_SECRET),
            'virtual_hosted_style_request': 'true',
        }
        if properties.contains(OssOptions.OSS_SECURITY_TOKEN):
            store_kwargs['session_token'] = properties.get(OssOptions.OSS_SECURITY_TOKEN)

        file_path_for_vortex = file_path_for_vortex.replace('oss://', 's3://')

    return file_path_for_vortex, store_kwargs


# Paimon never rewrites a data file in place, and every data file has a unique name. So a footer,
# read once, stays valid for the path, and a later open of the same file needs no footer IO.
_FOOTER_CACHE_SIZE = 1024
_footer_cache: "OrderedDict[Any, Any]" = OrderedDict()
_store_cache: Dict[Tuple[str, Tuple[Tuple[str, str], ...]], Any] = {}
_cache_lock = threading.Lock()


def _store_for(url: str, store_kwargs: Dict[str, str]) -> Tuple[Any, str]:
    """Return a shared store for the bucket of ``url``, and the key of ``url`` in it.

    A store reaches every object in its bucket, so one client serves all files with the same
    credentials. Creating a client per file costs a connection setup every time.
    """
    from vortex import store

    parsed = urlparse(url)
    root = f"{parsed.scheme}://{parsed.netloc}"
    key = parsed.path.lstrip('/')
    cache_key = (root, tuple(sorted((k, str(v)) for k, v in store_kwargs.items())))
    with _cache_lock:
        vortex_store = _store_cache.get(cache_key)

    if vortex_store is not None:
        return vortex_store, key

    # Make the client outside the lock. A fork waits for this lock, so it must stay short.
    # If two threads race, both make a client and the first one into the cache is kept.
    new_store = store.from_url(root, **store_kwargs)
    with _cache_lock:
        vortex_store = _store_cache.setdefault(cache_key, new_store)
    return vortex_store, key


def _cached_footer(cache_key: Any) -> Any:
    with _cache_lock:
        footer = _footer_cache.get(cache_key)
        if footer is not None:
            _footer_cache.move_to_end(cache_key)
        return footer


def _cache_footer(cache_key: Any, footer: Any) -> None:
    with _cache_lock:
        _footer_cache[cache_key] = footer
        _footer_cache.move_to_end(cache_key)
        while len(_footer_cache) > _FOOTER_CACHE_SIZE:
            _footer_cache.popitem(last=False)


def _before_fork() -> None:
    _cache_lock.acquire()


def _after_fork_in_parent() -> None:
    _cache_lock.release()


def _after_fork_in_child() -> None:
    global _cache_lock, _store_cache

    # The parent thread that held the lock does not exist in the child, so use a new lock.
    _cache_lock = threading.Lock()

    # A store client uses connections and runtime threads of the parent. The child makes its own.
    _store_cache = {}


if hasattr(os, 'register_at_fork'):
    # Like logging: a fork waits for the cache lock, and the child starts with a free lock.
    # DataLoader workers are usually forked, and they open Vortex files through this module.
    os.register_at_fork(before=_before_fork,
                        after_in_parent=_after_fork_in_parent,
                        after_in_child=_after_fork_in_child)


def _open_vortex_file(file_io: FileIO, file_path: str) -> Any:
    import vortex

    file_path_for_vortex, store_kwargs = to_vortex_specified(file_io, file_path)
    footer = _cached_footer(file_path_for_vortex)

    if store_kwargs:
        vortex_store, key = _store_for(file_path_for_vortex, store_kwargs)
        vortex_file = vortex.open(key, store=vortex_store, footer=footer)
    elif urlparse(file_path_for_vortex).scheme:
        vortex_file = vortex.open(file_path_for_vortex, footer=footer)
    else:
        vortex_file = vortex.open(file_path_for_vortex, footer=footer, memory_map=True)

    if footer is None:
        _cache_footer(file_path_for_vortex, vortex_file.footer)
    return vortex_file


@contextmanager
def open_vortex_file(file_io: FileIO, file_path: str) -> Iterator[Any]:
    """Open a Vortex data file of a Paimon table for reading.

    Local files are memory-mapped, HDFS files use FileIO, and object store files use a Vortex
    store. Keep the context open for the lifetime of any scans created from the file.
    """
    hdfs_location = _hdfs_location(file_io, file_path)
    if hdfs_location is not None:
        import vortex

        footer = _cached_footer(hdfs_location)
        with file_io.new_input_stream(file_path) as stream:
            vortex_file = vortex.open_readable(stream, footer=footer)
            if footer is None:
                _cache_footer(hdfs_location, vortex_file.footer)
            yield vortex_file
        return

    vortex_file = file_io.execute_with_fallback(
        file_path, "read", lambda delegate: _open_vortex_file(delegate, file_path))
    yield vortex_file


def _write_vortex_data(file_io: FileIO, path: str, data: Any, options: Any) -> None:
    file_path_for_vortex, store_kwargs = to_vortex_specified(file_io, path, "write")
    if store_kwargs:
        vortex_store, key = _store_for(file_path_for_vortex, store_kwargs)
        options.write(data, key, store=vortex_store)
    else:
        if not urlparse(file_path_for_vortex).scheme:
            os.makedirs(os.path.dirname(file_path_for_vortex), exist_ok=True)
        options.write(data, file_path_for_vortex)


def write_vortex_file(file_io: FileIO, path: str, data: Any, compact: bool = False,
                      edition: Optional[str] = None) -> None:
    """Write a PyArrow table or batch reader as a Vortex file, using FileIO for HDFS paths.

    ``compact`` selects the compact encodings, which make files smaller and reads slower.
    ``edition`` selects the Vortex edition, which sets the oldest Vortex version that can read
    the file. Without it, the default edition of the installed Vortex version is used.
    """
    from vortex.io import VortexWriteOptions

    options = VortexWriteOptions.compact() if compact else VortexWriteOptions.default()
    if edition:
        options = options.with_edition(edition)

    # Let Vortex validate the schema and edition before consuming the Arrow stream.
    if _hdfs_location(file_io, path) is not None:
        stream = file_io.new_output_stream(path)
        try:
            with stream as output:
                options.write_to(data, output)
        except BaseException as error:
            # The caller rolls back ordinary write failures after the stream is closed.
            if not isinstance(error, Exception):
                file_io.delete_quietly(path)
            raise
        return

    file_io.execute_with_fallback(
        path,
        "write",
        lambda delegate: _write_vortex_data(delegate, path, data, options),
        retry=False)
