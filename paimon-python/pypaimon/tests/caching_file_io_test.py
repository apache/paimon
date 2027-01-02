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
#  limitations under the License.
################################################################################

"""Tests for LocalDiskCacheManager, CachingInputStream, and CachingFileIO."""

import gc
import hashlib
import io
import multiprocessing
import os
import pickle
import shutil
import tempfile
import threading
import time
import tracemalloc
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, patch

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.filesystem.caching_file_io import (
    LocalDiskCacheManager,
    LocalMemoryCacheManager,
    CachingFileIO,
    CachingInputStream,
)
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO


class _CountingLocalFileIO(LocalFileIO):

    def __init__(self):
        super().__init__()
        self.opens = 0

    def new_input_stream(self, path):
        self.opens += 1
        return super().new_input_stream(path)


def _read_cached_twice(file_io, path, connection):
    values = []
    for _ in range(2):
        with file_io.new_input_stream(path) as stream:
            values.append(stream.read())
    connection.send((values, file_io._delegate.opens))
    connection.close()


def _read_independent_pickles(payload, path, connection):
    first = pickle.loads(payload)
    second = pickle.loads(payload)
    values = []
    for file_io in (first, second):
        with file_io.new_input_stream(path) as stream:
            values.append(stream.read())
    connection.send((values, first._delegate.opens, second._delegate.opens,
                     first._cache is second._cache))
    connection.close()


def _read_rest_cached_twice(file_io, path, connection):
    values = []
    for _ in range(2):
        with file_io.new_input_stream(path) as stream:
            values.append(stream.read())
    connection.send((values, file_io._cache.get_block(path, 0)))
    connection.close()


class LocalDiskCacheManagerTest(unittest.TestCase):

    def setUp(self):
        self.cache_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.cache_dir, ignore_errors=True)

    def test_put_and_get(self):
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        data = b"hello world block"
        cache.put_block("file1.index", 0, data)
        result = cache.get_block("file1.index", 0)
        self.assertEqual(data, result)

    def test_cache_miss(self):
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        result = cache.get_block("nonexistent", 0)
        self.assertIsNone(result)

    def test_different_keys(self):
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        cache.put_block("file1", 0, b"block0")
        cache.put_block("file1", 1, b"block1")
        cache.put_block("file2", 0, b"other0")

        self.assertEqual(b"block0", cache.get_block("file1", 0))
        self.assertEqual(b"block1", cache.get_block("file1", 1))
        self.assertEqual(b"other0", cache.get_block("file2", 0))

    def test_duplicate_put_is_noop(self):
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        cache.put_block("file1", 0, b"original")
        cache.put_block("file1", 0, b"duplicate")
        self.assertEqual(b"original", cache.get_block("file1", 0))

    def test_eviction(self):
        cache = LocalDiskCacheManager(self.cache_dir, max_size_bytes=100, block_size=64)
        cache.put_block("f", 0, b"a" * 60)
        cache.put_block("f", 1, b"b" * 60)
        # Total 120 > 100, at least one block should be evicted
        remaining_0 = cache.get_block("f", 0)
        remaining_1 = cache.get_block("f", 1)
        self.assertTrue(remaining_0 is None or remaining_1 is None)

    def test_eviction_of_block_removed_by_another_manager(self):
        cache = LocalDiskCacheManager(self.cache_dir, max_size_bytes=8, block_size=4)
        cache.put_block("f", 0, b"aaaa")

        # Another worker scans the directory and evicts block 0.
        other = LocalDiskCacheManager(self.cache_dir, max_size_bytes=8, block_size=4)
        other.put_block("g", 0, b"bbbb")
        other.put_block("g", 1, b"cccc")

        cache.put_block("f", 1, b"bbbb")
        cache.put_block("f", 2, b"cccc")
        cache.put_block("f", 3, b"dddd")
        self.assertEqual(b"cccc", cache.get_block("f", 2))
        self.assertEqual(b"dddd", cache.get_block("f", 3))

    def test_eviction_keeps_block_if_deletion_fails(self):
        cache = LocalDiskCacheManager(self.cache_dir, max_size_bytes=4, block_size=4)
        cache.put_block("f", 0, b"aaaa")
        with patch("os.unlink", side_effect=PermissionError("read-only cache")):
            cache.put_block("f", 1, b"bbbb")
        self.assertEqual(b"aaaa", cache.get_block("f", 0))
        self.assertEqual(8, cache._current_size)

    def test_scan_size_on_restart(self):
        cache1 = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        cache1.put_block("f", 0, b"x" * 100)
        cache1.put_block("f", 1, b"y" * 200)

        # Simulate restart: new cache instance on same directory
        cache2 = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        self.assertEqual(300, cache2._current_size)
        self.assertEqual(b"x" * 100, cache2.get_block("f", 0))
        self.assertEqual(b"y" * 200, cache2.get_block("f", 1))

    def test_restart_with_changed_block_size_does_not_reuse_blocks(self):
        # Blocks are sized by block_size, so a directory written with one size
        # must never satisfy reads made with another.
        cache1 = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        cache1.put_block("f", 0, b"x" * 64)

        for block_size in (32, 128, 256):
            cache2 = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=block_size)
            self.assertIsNone(cache2.get_block("f", 0))

        # The original block stays readable for a manager using its own size.
        cache3 = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        self.assertEqual(b"x" * 64, cache3.get_block("f", 0))

    def test_cache_dir_created(self):
        new_dir = os.path.join(self.cache_dir, "sub", "deep")
        LocalDiskCacheManager(new_dir, 2 ** 63 - 1, block_size=64)
        self.assertTrue(os.path.isdir(new_dir))

    def test_invalidate_after_restart_removes_all_block_sizes(self):
        for block_size in (32, 64):
            cache = LocalDiskCacheManager(self.cache_dir, 1024, block_size)
            cache.put_block("snapshot-2", 0, b"old")
            cache.put_block("snapshot-2", 9, b"last")
            cache.put_block("other/snapshot-2", 0, b"keep")
        cache = LocalDiskCacheManager(self.cache_dir, 1024, 128)
        cache.invalidate("snapshot-2")
        cache.invalidate("snapshot-2")
        self.assertEqual(8, cache._current_size)
        for block_size in (32, 64):
            reopened = LocalDiskCacheManager(self.cache_dir, 1024, block_size)
            self.assertIsNone(reopened.get_block("snapshot-2", 0))
            self.assertIsNone(reopened.get_block("snapshot-2", 9))
            self.assertEqual(b"keep", reopened.get_block("other/snapshot-2", 0))

    def test_legacy_cache_blocks_are_not_reused(self):
        old_key = hashlib.sha256(b"64:snapshot-2:0").hexdigest()
        directory = os.path.join(self.cache_dir, old_key[:2])
        os.makedirs(directory)
        with open(os.path.join(directory, old_key), "wb") as stream:
            stream.write(b"old")
        cache = LocalDiskCacheManager(self.cache_dir, 1024, 64)
        self.assertIsNone(cache.get_block("snapshot-2", 0))
        cache.put_block("snapshot-2", 0, b"new")
        self.assertEqual(b"new", cache.get_block("snapshot-2", 0))

    def test_invalidate_reports_failed_cache_removal(self):
        cache = LocalDiskCacheManager(self.cache_dir, 1024, 64)
        cache.put_block("snapshot-2", 0, b"old")
        with patch("os.unlink", side_effect=PermissionError("read-only cache")):
            with self.assertRaises(PermissionError):
                cache.invalidate("snapshot-2")
        self.assertEqual(3, cache._current_size)
        cache.invalidate("snapshot-2")
        self.assertEqual(0, cache._current_size)

    def test_concurrent_put_get(self):
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        errors = []

        def writer(idx):
            try:
                data = bytes([idx % 256]) * 100
                cache.put_block("concurrent", idx, data)
            except Exception as e:
                errors.append(e)

        def reader(idx):
            try:
                result = cache.get_block("concurrent", idx)
                if result is not None:
                    expected = bytes([idx % 256]) * 100
                    assert result == expected, f"Mismatch at {idx}"
            except Exception as e:
                errors.append(e)

        threads = []
        for i in range(20):
            threads.append(threading.Thread(target=writer, args=(i,)))
            threads.append(threading.Thread(target=reader, args=(i,)))
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual([], errors)

    def test_unlimited_cache_skips_eviction(self):
        cache = LocalDiskCacheManager(self.cache_dir, max_size_bytes=2 ** 63 - 1, block_size=64)
        for i in range(50):
            cache.put_block("f", i, b"x" * 100)
        # All 50 blocks should still be present
        for i in range(50):
            self.assertIsNotNone(cache.get_block("f", i))

    def test_high_priority_pool_protection_and_idle_capacity(self):
        for disk in (False, True):
            with self.subTest(disk=disk, case="protect_meta_and_global_index"):
                cache_dir = tempfile.mkdtemp()
                try:
                    cache = (
                        LocalDiskCacheManager(
                            cache_dir, max_size_bytes=40, block_size=10,
                            high_priority_pool_ratio=0.5)
                        if disk else LocalMemoryCacheManager(
                            max_size_bytes=40, block_size=10,
                            high_priority_pool_ratio=0.5)
                    )
                    cache.put_block("snapshot-1", 0, b"m" * 10)
                    cache.put_block("global-index-1.index", 0, b"g" * 10)
                    for i in range(4):
                        cache.put_block(f"data-{i}.parquet", 0, bytes([i]) * 10)

                    self.assertEqual(b"m" * 10, cache.get_block("snapshot-1", 0))
                    self.assertEqual(b"g" * 10, cache.get_block("global-index-1.index", 0))
                    self.assertIsNone(cache.get_block("data-0.parquet", 0))
                    self.assertIsNone(cache.get_block("data-1.parquet", 0))
                    self.assertEqual(bytes([2]) * 10, cache.get_block("data-2.parquet", 0))
                    self.assertEqual(bytes([3]) * 10, cache.get_block("data-3.parquet", 0))
                finally:
                    shutil.rmtree(cache_dir, ignore_errors=True)

            with self.subTest(disk=disk, case="data_uses_idle_capacity"):
                cache_dir = tempfile.mkdtemp()
                try:
                    cache = (
                        LocalDiskCacheManager(
                            cache_dir, max_size_bytes=40, block_size=10,
                            high_priority_pool_ratio=0.5)
                        if disk else LocalMemoryCacheManager(
                            max_size_bytes=40, block_size=10,
                            high_priority_pool_ratio=0.5)
                    )
                    for i in range(4):
                        cache.put_block(f"data-{i}.parquet", 0, bytes([i]) * 10)
                    for i in range(4):
                        self.assertEqual(bytes([i]) * 10, cache.get_block(f"data-{i}.parquet", 0))
                finally:
                    shutil.rmtree(cache_dir, ignore_errors=True)

            with self.subTest(disk=disk, case="zero_ratio_single_lru"):
                cache_dir = tempfile.mkdtemp()
                try:
                    cache = (
                        LocalDiskCacheManager(
                            cache_dir, max_size_bytes=30, block_size=10,
                            high_priority_pool_ratio=0.0)
                        if disk else LocalMemoryCacheManager(
                            max_size_bytes=30, block_size=10,
                            high_priority_pool_ratio=0.0)
                    )
                    cache.put_block("snapshot-1", 0, b"m" * 10)
                    for i in range(3):
                        cache.put_block(f"data-{i}.parquet", 0, bytes([i]) * 10)

                    self.assertIsNone(cache.get_block("snapshot-1", 0))
                    for i in range(3):
                        self.assertEqual(bytes([i]) * 10, cache.get_block(f"data-{i}.parquet", 0))
                finally:
                    shutil.rmtree(cache_dir, ignore_errors=True)

    def test_disk_restart_promotes_meta_on_get(self):
        first = LocalDiskCacheManager(
            self.cache_dir, max_size_bytes=30, block_size=10, high_priority_pool_ratio=0.5)
        first.put_block("snapshot-1", 0, b"m" * 10)

        reopened = LocalDiskCacheManager(
            self.cache_dir, max_size_bytes=30, block_size=10, high_priority_pool_ratio=0.5)
        self.assertEqual(b"m" * 10, reopened.get_block("snapshot-1", 0))
        for i in range(3):
            reopened.put_block(f"data-{i}.parquet", 0, bytes([i]) * 10)

        self.assertEqual(b"m" * 10, reopened.get_block("snapshot-1", 0))
        self.assertIsNone(reopened.get_block("data-0.parquet", 0))
        self.assertEqual(bytes([1]) * 10, reopened.get_block("data-1.parquet", 0))
        self.assertEqual(bytes([2]) * 10, reopened.get_block("data-2.parquet", 0))


class CachingInputStreamTest(unittest.TestCase):

    def setUp(self):
        self.cache_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.cache_dir, ignore_errors=True)

    def _make_file_io(self, data, path="test"):
        file_io = MagicMock()
        file_io.new_input_stream.side_effect = lambda p: io.BytesIO(data)
        file_io.get_file_size.side_effect = lambda p: len(data)
        return file_io

    def test_read_entire_file(self):
        data = b"abcdefghijklmnop"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        result = stream.read()
        self.assertEqual(data, result)

    def test_read_with_size(self):
        data = b"abcdefghijklmnop"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        self.assertEqual(b"abcde", stream.read(5))
        self.assertEqual(b"fghij", stream.read(5))
        self.assertEqual(b"klmnop", stream.read(10))

    def test_seek_and_read(self):
        data = b"0123456789abcdef"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        stream.seek(10)
        self.assertEqual(b"abcdef", stream.read())

    def test_seek_whence_1(self):
        data = b"0123456789"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        stream.read(3)
        stream.seek(2, 1)  # relative
        self.assertEqual(5, stream.tell())
        self.assertEqual(b"56789", stream.read())

    def test_seek_whence_2(self):
        data = b"0123456789"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        stream.seek(-3, 2)  # from end
        self.assertEqual(b"789", stream.read())

    def test_read_spanning_multiple_blocks(self):
        data = bytes(range(256)) * 4  # 1024 bytes
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=100)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        # Read across block boundary: block 0 ends at 100, block 1 starts at 100
        stream.seek(90)
        result = stream.read(30)  # 90..120, spans blocks 0 and 1
        self.assertEqual(data[90:120], result)

    def test_large_cached_read_uses_one_result_buffer(self):
        block_size = 256 * 1024
        data = b'x' * (32 * block_size)
        cache = LocalMemoryCacheManager(len(data), block_size=block_size)
        for i in range(32):
            cache.put_block('test', i, data[i * block_size:(i + 1) * block_size])
        for positioned in (False, True):
            with self.subTest(positioned=positioned):
                stream = CachingInputStream(self._make_file_io(data), 'test', cache)
                tracemalloc.start()
                try:
                    result = (stream.read_at(len(data), 0) if positioned else stream.read())
                    _, peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                self.assertEqual(data, result)
                self.assertEqual(0 if positioned else len(data), stream.tell())
                self.assertLess(peak, len(data) * 3 // 2)

    def test_cache_hit_avoids_remote_read(self):
        data = b"0123456789abcdef"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)

        # First read populates cache
        file_io1 = self._make_file_io(data)
        stream1 = CachingInputStream(file_io1, "test", cache)
        stream1.read()

        # Second stream: remote should not be called because all blocks are cached
        file_io2 = MagicMock()
        file_io2.get_file_size.side_effect = lambda p: len(data)
        stream2 = CachingInputStream(file_io2, "test", cache)
        result = stream2.read()
        self.assertEqual(data, result)
        file_io2.new_input_stream.assert_not_called()

    def test_concurrent_read_at_opens_one_remote_stream(self):
        # read_at is documented as thread-safe and is called concurrently by
        # the parallel readers, so a cold stream must be opened exactly once.
        data = bytes(i % 251 for i in range(200000))
        opened = []
        lock = threading.Lock()

        class _SeekOnlyStream(io.BytesIO):
            def fileno(self):
                raise OSError("no fileno")

        file_io = MagicMock()
        file_io.get_file_size.side_effect = lambda p: len(data)

        def open_stream(path):
            # Hold the opener briefly so concurrent misses overlap.
            time.sleep(0.02)
            stream = _SeekOnlyStream(data)
            with lock:
                opened.append(stream)
            return stream

        file_io.new_input_stream.side_effect = open_stream

        cache = LocalMemoryCacheManager(2 ** 63 - 1, block_size=4096)
        stream = CachingInputStream(file_io, "test.index", cache)
        errors = []

        def reader(offset):
            try:
                self.assertEqual(data[offset:offset + 100], stream.read_at(100, offset))
            except Exception as error:  # noqa: B902 - surfaced through errors
                errors.append(error)

        threads = [threading.Thread(target=reader, args=(i * 7000,)) for i in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual([], errors)
        self.assertEqual(1, len(opened))

        # Closing the stream must leave no remote stream behind.
        stream.close()
        self.assertTrue(all(opened_stream.closed for opened_stream in opened))

    def test_read_empty(self):
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(b""), "test", cache)
        self.assertEqual(b"", stream.read())

    def test_read_at_eof(self):
        data = b"abc"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        stream.read()
        self.assertEqual(b"", stream.read(10))

    def test_context_manager(self):
        data = b"test"
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        file_io = self._make_file_io(data)
        with CachingInputStream(file_io, "test", cache):
            pass

    def test_partial_last_block(self):
        data = b"abcdefghij"  # 10 bytes, block_size=8 -> block0=8, block1=2
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=8)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        result = stream.read()
        self.assertEqual(data, result)
        # Verify block 1 is only 2 bytes
        self.assertEqual(b"ij", cache.get_block("test", 1))

    def test_reads_stay_correct_after_block_size_change(self):
        # A disk cache directory outlives the process, so reopening it with a
        # different block-size must re-fetch rather than reuse stale blocks.
        data = bytes(i % 251 for i in range(4096))
        for first, second in [(64, 256), (256, 64), (128, 512)]:
            with self.subTest(first=first, second=second):
                cache_dir = tempfile.mkdtemp()
                try:
                    warm = LocalDiskCacheManager(cache_dir, 2 ** 63 - 1, block_size=first)
                    CachingInputStream(self._make_file_io(data), "test", warm).read()

                    cache = LocalDiskCacheManager(cache_dir, 2 ** 63 - 1, block_size=second)
                    stream = CachingInputStream(self._make_file_io(data), "test", cache)
                    self.assertEqual(data, stream.read())
                    self.assertEqual(data[512:1024], stream.read_at(512, 512))
                finally:
                    shutil.rmtree(cache_dir, ignore_errors=True)

    def test_coalesce_cold_blocks_and_preserve_cursor(self):
        data = b"abcdefghijklmn"
        cache = LocalMemoryCacheManager(1024, block_size=4)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        stream.seek(2)
        with patch.object(stream, '_read_remote', wraps=stream._read_remote) as remote:
            self.assertEqual(data[1:13], stream.read_at(12, 1))
            self.assertEqual(2, stream.tell())
            remote.assert_called_once_with(0, 14)
            self.assertEqual(data[2:], stream.read())
            self.assertEqual(14, stream.tell())
            self.assertEqual(1, remote.call_count)
        self.assertEqual(b"mn", cache.get_block("test", 3))

    def test_coalescing_does_not_download_cached_holes(self):
        data = b"abcdefghijklmn"
        cache = LocalMemoryCacheManager(1024, block_size=4)
        cache.put_block("test", 1, data[4:8])
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        with patch.object(stream, '_read_remote', wraps=stream._read_remote) as remote:
            self.assertEqual(data[1:], stream.read_at(13, 1))
            self.assertEqual([(0, 4), (8, 6)], [c.args for c in remote.call_args_list])

    def test_coalescing_bounds_blocks_and_bytes(self):
        for block_size, blocks in [(4, 40), (1024 * 1024, 10), (9 * 1024 * 1024, 2)]:
            with self.subTest(block_size=block_size):
                data = b"x" * (block_size * blocks)
                cache = LocalMemoryCacheManager(len(data), block_size=block_size)
                stream = CachingInputStream(self._make_file_io(data), "test", cache)
                with patch.object(stream, '_read_remote', wraps=stream._read_remote) as remote:
                    self.assertEqual(data, stream.read())
                    self.assertEqual(2, remote.call_count)
                    self.assertEqual(len(data), sum(c.args[1] for c in remote.call_args_list))
                    for call in remote.call_args_list:
                        self.assertLessEqual(call.args[1], max(block_size, 8 * 1024 * 1024))

    def test_coalesced_short_response_returns_uncached_prefix(self):
        data = b"abcdefghijkl"
        cache = LocalMemoryCacheManager(1024, block_size=4)
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        with patch.object(stream, '_read_remote', return_value=data[:-1]):
            self.assertEqual(data[:-1], stream.read())
        self.assertEqual(len(data) - 1, stream.tell())
        for i in range(3):
            self.assertIsNone(cache.get_block("test", i))
        self.assertEqual(data[-1:], stream.read())
        stream.seek(0)
        self.assertEqual(data, stream.read())

    def test_coalesced_short_response_stops_before_cached_hole(self):
        data = b"abcdefghijkl"
        cache = LocalMemoryCacheManager(1024, block_size=4)
        cache.put_block("test", 2, data[8:12])
        stream = CachingInputStream(self._make_file_io(data), "test", cache)
        with patch.object(stream, '_read_remote', return_value=b"abc"):
            self.assertEqual(b"abc", stream.read_at(12, 0))
        self.assertEqual(0, stream.tell())
        self.assertIsNone(cache.get_block("test", 0))

    def test_coalesced_positioned_source(self):
        data = b"abcdefghijkl"

        class PositionedStream:
            def __init__(self):
                self.calls = []

            def read_at(self, size, offset):
                self.calls.append((size, offset))
                return data[offset:offset + size]

        source = PositionedStream()
        file_io = self._make_file_io(data)
        file_io.new_input_stream.side_effect = lambda p: source
        stream = CachingInputStream(file_io, "test", LocalMemoryCacheManager(1024, block_size=4))
        self.assertEqual(data[1:], stream.read_at(11, 1))
        self.assertEqual([(12, 0)], source.calls)
        self.assertEqual(0, stream.tell())

    def test_coalesced_seek_source_handles_short_chunks(self):
        data = b"abcdefghijkl"

        class ShortChunkStream(io.BytesIO):
            def read(self, size=-1):
                return super().read(min(size, 3))

        file_io = self._make_file_io(data)
        file_io.new_input_stream.side_effect = lambda p: ShortChunkStream(data)
        stream = CachingInputStream(file_io, "test", LocalMemoryCacheManager(1024, block_size=4))
        self.assertEqual(data, stream.read())


class CachingFileIOTest(unittest.TestCase):

    def setUp(self):
        self.cache_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.cache_dir, ignore_errors=True)

    def _make_delegate(self, path_to_data):
        delegate = MagicMock()

        def new_input_stream(path):
            return io.BytesIO(path_to_data.get(path, b""))

        def get_file_size(path):
            return len(path_to_data.get(path, b""))

        delegate.new_input_stream.side_effect = new_input_stream
        delegate.get_file_size.side_effect = get_file_size
        return delegate

    def test_meta_file_is_cached(self):
        data = b"snapshot data"
        delegate = self._make_delegate({"snapshot-1": data})
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        # First read
        with caching_io.new_input_stream("snapshot-1") as s:
            result1 = s.read()
        self.assertEqual(data, result1)

        # Second read should hit cache (returns CachingInputStream)
        with caching_io.new_input_stream("snapshot-1") as s:
            result2 = s.read()
        self.assertEqual(data, result2)
        # get_file_size called only once — second stream gets size from cache
        self.assertEqual(1, delegate.get_file_size.call_count)

    def test_invalidate_reloads_blocks_and_length_only_for_target(self):
        for disk in (False, True):
            with self.subTest(disk=disk):
                cache = (LocalDiskCacheManager(self.cache_dir, 1024, 4) if disk
                         else LocalMemoryCacheManager(1024, 4))
                values = {"snapshot-2": b"old contents", "other/schema-1": b"keep"}
                delegate = self._make_delegate(values)
                file_io = CachingFileIO(delegate, cache)
                self.assertEqual(values["snapshot-2"], file_io.read_file_utf8("snapshot-2").encode())
                self.assertEqual("keep", file_io.read_file_utf8("other/schema-1"))
                for value in (b"x", b"a longer replacement"):
                    values["snapshot-2"] = value
                    file_io.invalidate_cache(["snapshot-2"])
                    self.assertEqual(-1, cache.get_file_size("snapshot-2"))
                    self.assertEqual(4, cache.get_file_size("other/schema-1"))
                    self.assertEqual(b"keep", cache.get_block("other/schema-1", 0))
                    self.assertEqual(4, cache._current_size)
                    delegate.new_input_stream.reset_mock()
                    delegate.get_file_size.reset_mock()
                    self.assertEqual("keep", file_io.read_file_utf8("other/schema-1"))
                    delegate.new_input_stream.assert_not_called()
                    delegate.get_file_size.assert_not_called()
                    self.assertEqual(value.decode(), file_io.read_file_utf8("snapshot-2"))

    def test_concurrent_fills_keep_one_copy_of_a_disk_block(self):
        path = 'manifest-abc'
        data = b'x' * 64
        delegate = self._make_delegate({path: data})
        cache = LocalDiskCacheManager(self.cache_dir, max_size_bytes=len(data), block_size=len(data))
        file_io = CachingFileIO(delegate, cache)

        def read():
            with file_io.new_input_stream(path) as stream:
                return stream.read()

        # Both readers miss the same block before either temporary file is published.
        barrier = threading.Barrier(2, timeout=10)
        rename = os.rename

        def publish(src, dst):
            barrier.wait()
            rename(src, dst)

        with patch('os.rename', side_effect=publish), ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(read) for _ in range(2)]
            self.assertEqual([f.result() for f in futures], [data, data])

        delegate.new_input_stream.reset_mock()
        self.assertEqual(data, read())
        delegate.new_input_stream.assert_not_called()

    def test_manifest_file_is_cached(self):
        data = b"manifest data"
        delegate = self._make_delegate({"manifest-abc": data})
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        with caching_io.new_input_stream("manifest-abc") as s:
            self.assertEqual(data, s.read())

    def test_global_index_file_is_cached(self):
        data = b"index data"
        delegate = self._make_delegate({"global-index-uuid.index": data})
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        with caching_io.new_input_stream("global-index-uuid.index") as s:
            self.assertEqual(data, s.read())

    def test_bucket_index_file_not_cached_by_default(self):
        data = b"bucket index"
        delegate = self._make_delegate({"index-uuid-0": data})
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        result = caching_io.new_input_stream("index-uuid-0")
        self.assertNotIsInstance(result, CachingInputStream)
        self.assertEqual(data, result.read())
        delegate.get_file_size.assert_not_called()

    def test_bucket_index_cached_when_in_whitelist(self):
        from pypaimon.execution.python.utils.file_type import FileType
        data = b"bucket index"
        delegate = self._make_delegate({"index-uuid-0": data})
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        whitelist = {FileType.META, FileType.GLOBAL_INDEX, FileType.BUCKET_INDEX}
        caching_io = CachingFileIO(delegate, cache, whitelist)

        with caching_io.new_input_stream("index-uuid-0") as s:
            self.assertEqual(data, s.read())

    def test_custom_whitelist_meta_only(self):
        from pypaimon.execution.python.utils.file_type import FileType
        delegate = self._make_delegate({
            "snapshot-1": b"snap",
            "global-index-uuid.index": b"idx",
        })
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache, {FileType.META})

        with caching_io.new_input_stream("snapshot-1") as s:
            self.assertIsInstance(s, CachingInputStream)

        result = caching_io.new_input_stream("global-index-uuid.index")
        self.assertNotIsInstance(result, CachingInputStream)

    def test_structured_data_cache_preserves_existing_selectors(self):
        from pypaimon.execution.python.filesystem.caching_file_io import LocalMemoryCacheManager
        from pypaimon.execution.python.utils.file_type import FileType

        for disk in (False, True):
            for whitelist in ('meta,global-index', 'data', 'structured-data',
                              'meta,global-index,structured-data', '*'):
                for name in ('data.parquet', 'data.blob', 'data.orc', 'data.avro',
                             'data.row', 'data.mosaic', 'data.vortex', 'data.lance',
                             'data.video', 'data.unknown', 'data.parquet.index',
                             'snapshot-1', 'snapshot-1.blob'):
                    with self.subTest(disk=disk, whitelist=whitelist, name=name):
                        with tempfile.TemporaryDirectory() as directory:
                            cache = (LocalDiskCacheManager(directory, 1024, block_size=4) if disk
                                     else LocalMemoryCacheManager(1024, block_size=4))
                            delegate = self._make_delegate({name: b'abcdefgh'})
                            caching_io = CachingFileIO(
                                delegate, cache, FileType.parse_whitelist(whitelist))
                            if whitelist == '*':
                                cached = True
                            elif whitelist == 'data':
                                cached = name.startswith('data.') and not name.endswith('.index')
                            elif whitelist == 'structured-data':
                                cached = name in (
                                    'data.parquet', 'data.orc', 'data.avro',
                                    'data.row', 'data.mosaic')
                            elif whitelist == 'meta,global-index,structured-data':
                                cached = name in (
                                    'data.parquet', 'data.orc', 'data.avro', 'data.row',
                                    'data.mosaic', 'snapshot-1', 'snapshot-1.blob')
                            else:
                                cached = name.startswith('snapshot-')
                            for _ in range(2):
                                with caching_io.new_input_stream(name) as stream:
                                    stream.seek(1)
                                    self.assertEqual(b'bcdefg', stream.read(6))
                            self.assertEqual(1 if cached else 2,
                                             delegate.new_input_stream.call_count)
                            if not cached:
                                delegate.get_file_size.assert_not_called()

    def test_data_whitelist_still_caches_blob(self):
        from pypaimon.execution.python.utils.file_type import FileType
        delegate = self._make_delegate({"data.blob": b"abcdefgh"})
        cache = LocalDiskCacheManager(self.cache_dir, 1024, block_size=4)
        caching_io = CachingFileIO(delegate, cache, {FileType.DATA})
        for _ in range(2):
            with caching_io.new_input_stream("data.blob") as stream:
                self.assertEqual(b"abcdefgh", stream.read())
        delegate.new_input_stream.assert_called_once()

    def test_data_file_not_cached(self):
        data = b"data content"
        delegate = self._make_delegate({"data-abc.orc": data})
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        result = caching_io.new_input_stream("data-abc.orc")
        # Should be raw BytesIO, not CachingInputStream
        self.assertNotIsInstance(result, CachingInputStream)
        self.assertEqual(data, result.read())
        # get_file_size should NOT be called for data files
        delegate.get_file_size.assert_not_called()

    def test_file_index_not_cached(self):
        data = b"file index content"
        delegate = self._make_delegate({"data-abc.orc.index": data})
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        result = caching_io.new_input_stream("data-abc.orc.index")
        self.assertNotIsInstance(result, CachingInputStream)
        self.assertEqual(data, result.read())
        delegate.get_file_size.assert_not_called()

    def test_delegate_methods_forwarded(self):
        delegate = MagicMock()
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        caching_io.exists("/some/path")
        delegate.exists.assert_called_once_with("/some/path")

        caching_io.mkdirs("/some/dir")
        delegate.mkdirs.assert_called_once_with("/some/dir")

        caching_io.delete("/some/file", recursive=True)
        delegate.delete.assert_called_once_with("/some/file", True)

        caching_io.rename("/src", "/dst")
        delegate.rename.assert_called_once_with("/src", "/dst")

        caching_io.get_file_status("/path")
        delegate.get_file_status.assert_called_once_with("/path")

        caching_io.list_status("/dir")
        delegate.list_status.assert_called_once_with("/dir")

        caching_io.new_output_stream("/out")
        delegate.new_output_stream.assert_called_once_with("/out")

    def test_pickle_preserves_memory_cache_configuration(self):
        from pypaimon.execution.python.utils.file_type import FileType

        cache = LocalMemoryCacheManager(128, block_size=64, high_priority_pool_ratio=0.4)
        cache.put_block("snapshot-1", 0, b"parent data")
        cache.put_file_size("snapshot-1", 11)
        caching_io = CachingFileIO(
            _CountingLocalFileIO(), cache, {FileType.META})
        restored = pickle.loads(pickle.dumps(caching_io))

        self.assertIsInstance(restored._cache, LocalMemoryCacheManager)
        self.assertEqual(128, restored._cache._max_size_bytes)
        self.assertEqual(64, restored._cache.block_size)
        self.assertEqual(0.4, restored._cache._high_priority_pool_ratio)
        self.assertIsNone(restored._cache.get_block("snapshot-1", 0))
        self.assertEqual(-1, restored._cache.get_file_size("snapshot-1"))
        self.assertEqual({FileType.META}, restored._whitelist)
        self.assertEqual(b"parent data", cache.get_block("snapshot-1", 0))
        self.assertIsNot(cache._lock, restored._cache._lock)

    def test_pickle_preserves_disk_cache_configuration(self):
        cache = LocalDiskCacheManager(
            self.cache_dir, 128, block_size=64, high_priority_pool_ratio=0.4)
        cache.put_block("snapshot-1", 0, b"persisted block")
        restored = pickle.loads(pickle.dumps(
            CachingFileIO(_CountingLocalFileIO(), cache)))
        self.assertIsInstance(restored._cache, LocalDiskCacheManager)
        self.assertEqual(self.cache_dir, restored._cache._cache_dir)
        self.assertEqual(128, restored._cache._max_size_bytes)
        self.assertEqual(64, restored._cache.block_size)
        self.assertEqual(0.4, restored._cache._high_priority_pool_ratio)
        self.assertEqual(b"persisted block",
                         restored._cache.get_block("snapshot-1", 0))
        self.assertIsNot(cache._lock, restored._cache._lock)

    def test_pickle_preserves_shared_cache(self):
        cache = LocalMemoryCacheManager(128, 64)
        first, second = pickle.loads(pickle.dumps((
            CachingFileIO(_CountingLocalFileIO(), cache),
            CachingFileIO(_CountingLocalFileIO(), cache))))
        self.assertIs(first._cache, second._cache)
        first._cache.put_block("snapshot-1", 0, b"worker block")
        self.assertEqual(b"worker block",
                         second._cache.get_block("snapshot-1", 0))

    def test_independent_pickles_reuse_worker_cache(self):
        for disk in (False, True):
            with self.subTest(disk=disk):
                cache = (LocalDiskCacheManager(
                    os.path.join(self.cache_dir, "blocks"), 128, 64)
                    if disk else LocalMemoryCacheManager(128, 64))
                payload = pickle.dumps(CachingFileIO(_CountingLocalFileIO(), cache))
                first = pickle.loads(payload)
                second = pickle.loads(payload)
                self.assertIs(first._cache, second._cache)
                self.assertIsNot(cache, first._cache)
                first._cache.put_block("snapshot-1", 0, b"worker block")
                self.assertEqual(b"worker block",
                                 second._cache.get_block("snapshot-1", 0))

    def test_separate_memory_cache_identities_remain_isolated(self):
        first = pickle.loads(pickle.dumps(LocalMemoryCacheManager(128, 64)))
        second = pickle.loads(pickle.dumps(LocalMemoryCacheManager(128, 64)))
        self.assertIsNot(first, second)
        first.put_block("snapshot-1", 0, b"first catalog")
        self.assertIsNone(second.get_block("snapshot-1", 0))

    def test_active_manager_survives_recent_cache_eviction(self):
        payload = pickle.dumps(LocalMemoryCacheManager(128, 64))
        first = pickle.loads(payload)
        first.put_block("snapshot-1", 0, b"worker block")
        for _ in range(9):
            pickle.loads(pickle.dumps(LocalMemoryCacheManager(128, 64)))
        second = pickle.loads(payload)
        self.assertIs(first, second)
        self.assertEqual(b"worker block", second.get_block("snapshot-1", 0))

    def test_recent_manager_survives_task_teardown(self):
        payload = pickle.dumps(LocalMemoryCacheManager(128, 64))
        first = pickle.loads(payload)
        first.put_block("snapshot-1", 0, b"worker block")
        del first
        gc.collect()
        second = pickle.loads(payload)
        self.assertEqual(b"worker block", second.get_block("snapshot-1", 0))

    def test_concurrent_restore_creates_one_manager(self):
        payload = pickle.dumps(LocalMemoryCacheManager(128, 64))
        barrier = threading.Barrier(8)
        constructor_calls = []
        original_init = LocalMemoryCacheManager.__init__

        def slow_init(manager, *args, **kwargs):
            constructor_calls.append(1)
            threading.Event().wait(0.1)
            original_init(manager, *args, **kwargs)

        def restore():
            barrier.wait(5)
            return pickle.loads(payload)

        with patch.object(LocalMemoryCacheManager, "__init__", slow_init):
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = [pool.submit(restore) for _ in range(8)]
                restored = [future.result(timeout=10) for future in futures]
        self.assertEqual(1, len(constructor_calls))
        self.assertTrue(all(manager is restored[0] for manager in restored))

    def test_pickle_disabled_cache(self):
        restored = pickle.loads(pickle.dumps(
            CachingFileIO(_CountingLocalFileIO(), None)))
        self.assertIsNone(restored._cache)

    def test_spawn_worker_reuses_cached_blocks(self):
        path = os.path.join(self.cache_dir, "snapshot-1")
        with open(path, "wb") as output:
            output.write(b"cached data")
        for disk in (False, True):
            with self.subTest(disk=disk):
                cache = (LocalDiskCacheManager(
                    os.path.join(self.cache_dir, "blocks"), 128, 64)
                    if disk else LocalMemoryCacheManager(128, 64))
                caching_io = CachingFileIO(_CountingLocalFileIO(), cache)
                context = multiprocessing.get_context("spawn")
                parent, child = context.Pipe()
                process = context.Process(
                    target=_read_cached_twice, args=(caching_io, path, child))
                process.start()
                child.close()
                try:
                    self.assertTrue(parent.poll(30), "worker timed out")
                    values, opens = parent.recv()
                    process.join(10)
                    self.assertEqual(0, process.exitcode)
                    self.assertEqual([b"cached data", b"cached data"], values)
                    self.assertEqual(1, opens)
                finally:
                    parent.close()
                    if process.is_alive():
                        process.terminate()
                    process.join(10)

    def test_spawn_worker_reuses_cache_across_independent_pickles(self):
        path = os.path.join(self.cache_dir, "snapshot-1")
        with open(path, "wb") as output:
            output.write(b"cached data")
        cache = LocalMemoryCacheManager(128, 64)
        payload = pickle.dumps(CachingFileIO(_CountingLocalFileIO(), cache))
        context = multiprocessing.get_context("spawn")
        parent, child = context.Pipe()
        process = context.Process(
            target=_read_independent_pickles, args=(payload, path, child))
        process.start()
        child.close()
        try:
            self.assertTrue(parent.poll(30), "worker timed out")
            values, first_opens, second_opens, shared = parent.recv()
            process.join(10)
            self.assertEqual(0, process.exitcode)
            self.assertEqual([b"cached data", b"cached data"], values)
            self.assertEqual((1, 0), (first_opens, second_opens))
            self.assertTrue(shared)
        finally:
            parent.close()
            if process.is_alive():
                process.terminate()
            process.join(10)

    def test_spawn_rest_file_io_preserves_cache_wrapper(self):
        from pypaimon.execution.python.rest.rest_token import RESTToken
        from pypaimon.execution.python.rest.rest_token_file_io import RESTTokenFileIO
        from pypaimon.common.identifier import Identifier
        from pypaimon.common.options import Options

        path = os.path.join(self.cache_dir, "snapshot-1")
        with open(path, "wb") as output:
            output.write(b"cached data")
        delegate = RESTTokenFileIO(
            Identifier.create("db", "t"), "file://" + self.cache_dir,
            Options({"uri": "http://127.0.0.1:1", "token.provider": "bear",
                     "token": "local-test-token"}))
        delegate.token = RESTToken({}, 2 ** 63 - 1)
        file_io = CachingFileIO(delegate, LocalMemoryCacheManager(128, 64))
        restored = pickle.loads(pickle.dumps(file_io))
        self.assertIsInstance(restored._delegate, RESTTokenFileIO)
        self.assertIsInstance(restored._cache, LocalMemoryCacheManager)

        context = multiprocessing.get_context("spawn")
        parent, child = context.Pipe()
        process = context.Process(
            target=_read_rest_cached_twice, args=(file_io, path, child))
        process.start()
        child.close()
        try:
            self.assertTrue(parent.poll(30), "worker timed out")
            values, cached_block = parent.recv()
            process.join(10)
            self.assertEqual(0, process.exitcode)
            self.assertEqual([b"cached data", b"cached data"], values)
            self.assertEqual(b"cached data", cached_block)
        finally:
            parent.close()
            if process.is_alive():
                process.terminate()
            process.join(10)

    def test_to_filesystem_path_forwarded_to_delegate(self):
        delegate = MagicMock()
        delegate.to_filesystem_path.side_effect = lambda p: p.replace("oss://", "")
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        self.assertEqual("bucket/key", caching_io.to_filesystem_path("oss://bucket/key"))
        delegate.to_filesystem_path.assert_called_once_with("oss://bucket/key")

    def test_write_parquet_when_enable_local_cache(self):
        import pyarrow as pa
        from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO

        delegate = LocalFileIO()
        cache = LocalDiskCacheManager(self.cache_dir, 2 ** 63 - 1, block_size=64)
        caching_io = CachingFileIO(delegate, cache)

        out_path = os.path.join(self.cache_dir, "data.parquet")
        table = pa.table({"a": [1, 2, 3]})
        caching_io.write_parquet(out_path, table)

        self.assertTrue(os.path.exists(out_path))
        self.assertEqual(table, pa.parquet.read_table(out_path))

    def test_file_io_for_data_wraps_cache_when_data_token_enabled(self):
        from pypaimon.execution.python.catalog.rest_catalog import RESTCatalog
        from pypaimon.common.identifier import Identifier
        from pypaimon.common.options.options import Options

        catalog = MagicMock(spec=RESTCatalog)
        catalog.data_token_enabled = True
        catalog.fuse_enabled = False
        catalog._fuse_resolver = None
        catalog.context = MagicMock()
        catalog.context.options = Options({
            'local-cache.enabled': 'true',
            'local-cache.dir': self.cache_dir,
            'local-cache.whitelist': 'meta,global-index,data',
        })
        catalog._cache_manager = CachingFileIO.create_cache_manager(
            catalog.context.options)
        catalog.file_io_for_data = RESTCatalog.file_io_for_data.__get__(
            catalog, RESTCatalog)

        file_io = catalog.file_io_for_data(
            "oss://catalog/db1/table1", Identifier.create("db1", "table1"))

        self.assertIsInstance(
            file_io, CachingFileIO,
            msg="Cache wrap should apply even when data-token.enabled=true; "
                "currently bypassed in DLF mode (RESTTokenFileIO returned).")

    def test_default_memory_cache_max_size_capped(self):
        from pypaimon.common.options.options import Options
        from pypaimon.execution.python.filesystem.caching_file_io import LocalMemoryCacheManager

        cache = CachingFileIO.create_cache_manager(Options({
            'local-cache.enabled': 'true',
        }))
        self.assertIsInstance(cache, LocalMemoryCacheManager)
        self.assertEqual(
            cache._max_size_bytes, 256 * 1024 * 1024,
            msg="Memory cache without explicit max-size should default to "
                "256 MB, not unlimited (OOM risk).")

    def test_default_disk_cache_max_size_capped(self):
        from pypaimon.common.options.options import Options
        from pypaimon.execution.python.filesystem.caching_file_io import LocalDiskCacheManager

        cache = CachingFileIO.create_cache_manager(Options({
            'local-cache.enabled': 'true',
            'local-cache.dir': self.cache_dir,
        }))
        self.assertIsInstance(cache, LocalDiskCacheManager)
        self.assertEqual(
            cache._max_size_bytes, 10 * 1024 * 1024 * 1024,
            msg="Disk cache without explicit max-size should default to "
                "10 GB, not unlimited (disk-full risk).")

    def test_shared_disk_cache_requires_dir_and_max_size(self):
        from pypaimon.common.options.options import Options
        from pypaimon.execution.python.filesystem.caching_file_io import SharedLocalDiskCacheManager

        with self.assertRaises(ValueError):
            CachingFileIO.create_cache_manager(Options({
                'local-cache.enabled': 'true',
                'local-cache.shared': 'true',
                'local-cache.max-size': '1mb',
            }))

        with self.assertRaises(ValueError):
            CachingFileIO.create_cache_manager(Options({
                'local-cache.enabled': 'true',
                'local-cache.shared': 'true',
                'local-cache.dir': self.cache_dir,
            }))

        cache = CachingFileIO.create_cache_manager(Options({
            'local-cache.enabled': 'true',
            'local-cache.shared': 'true',
            'local-cache.dir': self.cache_dir,
            'local-cache.max-size': '1mb',
        }))
        self.assertIsInstance(cache, SharedLocalDiskCacheManager)
        self.assertEqual(1 * 1024 * 1024, cache._max_size_bytes)


class ConfigOptionsTest(unittest.TestCase):

    def test_local_cache_options_defaults(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions

        opts = CoreOptions(Options({}))
        self.assertFalse(opts.get(py_options.LOCAL_CACHE_ENABLED))
        self.assertIsNone(opts.get(py_options.LOCAL_CACHE_DIR))
        self.assertIsNone(opts.get(py_options.LOCAL_CACHE_MAX_SIZE))
        self.assertEqual(1 * 1024 * 1024, opts.get(py_options.LOCAL_CACHE_BLOCK_SIZE).get_bytes())
        self.assertEqual("meta,global-index", opts.get(py_options.LOCAL_CACHE_WHITELIST))
        self.assertFalse(opts.get(py_options.LOCAL_CACHE_SHARED))
        self.assertEqual(0.25, opts.get(py_options.LOCAL_CACHE_HIGH_PRIORITY_POOL_RATIO))

    def test_local_cache_options_custom(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions

        opts = CoreOptions(Options({
            "local-cache.enabled": "true",
            "local-cache.dir": "/custom/cache",
            "local-cache.max-size": "2gb",
            "local-cache.block-size": "4mb",
            "local-cache.whitelist": "meta,global-index,bucket-index",
            "local-cache.shared": "true",
            "local-cache.high-priority-pool-ratio": "0.4",
        }))
        self.assertTrue(opts.get(py_options.LOCAL_CACHE_ENABLED))
        self.assertEqual("/custom/cache", opts.get(py_options.LOCAL_CACHE_DIR))
        self.assertEqual(2 * 1024 * 1024 * 1024, opts.get(py_options.LOCAL_CACHE_MAX_SIZE).get_bytes())
        self.assertEqual(4 * 1024 * 1024, opts.get(py_options.LOCAL_CACHE_BLOCK_SIZE).get_bytes())
        self.assertEqual("meta,global-index,bucket-index", opts.get(py_options.LOCAL_CACHE_WHITELIST))
        self.assertTrue(opts.get(py_options.LOCAL_CACHE_SHARED))
        self.assertEqual(0.4, opts.get(py_options.LOCAL_CACHE_HIGH_PRIORITY_POOL_RATIO))

    def test_local_cache_high_priority_pool_ratio_invalid(self):
        from pypaimon.common.options import Options

        for bad in ("-0.1", "1.0", "NaN", "inf", "-inf"):
            with self.subTest(value=bad):
                with self.assertRaises(ValueError):
                    CachingFileIO.create_cache_manager(Options({
                        "local-cache.enabled": "true",
                        "local-cache.high-priority-pool-ratio": bad,
                    }))

        for bad_direct in (True, False, -0.1, 1.0, float("nan"), float("inf")):
            with self.subTest(direct=bad_direct):
                with self.assertRaises(ValueError):
                    LocalMemoryCacheManager(128, block_size=64, high_priority_pool_ratio=bad_direct)


if __name__ == '__main__':
    unittest.main()
