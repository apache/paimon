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

"""Tests for SharedLocalDiskCacheManager."""

import multiprocessing
import os
import pickle
import re
import shutil
import stat
import tempfile
import unittest

from pypaimon.common.options import Options
from pypaimon.execution.python.filesystem.caching_file_io import (
    CachingFileIO,
    LocalDiskCacheManager,
    SharedLocalDiskCacheManager,
)
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.execution.python.filesystem.shared_disk_cache import (
    HEADER_SIZE,
    SHARED_CACHE_SUBDIR,
)


class _CountingLocalFileIO(LocalFileIO):

    def __init__(self):
        super().__init__()
        self.opens = 0

    def new_input_stream(self, path):
        self.opens += 1
        return super().new_input_stream(path)


def _disk_block_bytes(cache_dir: str) -> int:
    root = os.path.join(cache_dir, SHARED_CACHE_SUBDIR)
    total = 0
    for entry in os.scandir(root):
        if not re.fullmatch(r"[0-9a-f]{2}", entry.name) or not entry.is_dir(follow_symlinks=False):
            continue
        for item in os.scandir(entry.path):
            if re.fullmatch(r"[0-9a-f]{64}", item.name) and item.is_file(follow_symlinks=False):
                total += item.stat(follow_symlinks=False).st_size
    return total


def _list_block_files(cache_dir: str):
    root = os.path.join(cache_dir, SHARED_CACHE_SUBDIR)
    files = []
    for entry in os.scandir(root):
        if not re.fullmatch(r"[0-9a-f]{2}", entry.name) or not entry.is_dir(follow_symlinks=False):
            continue
        for item in os.scandir(entry.path):
            if re.fullmatch(r"[0-9a-f]{64}", item.name) and item.is_file(follow_symlinks=False):
                files.append(item.path)
    return files


def _worker_read_file(cache_dir, max_size, block_size, file_path, conn):
    delegate = _CountingLocalFileIO()
    cache = SharedLocalDiskCacheManager(cache_dir, max_size, block_size=block_size)
    file_io = CachingFileIO(delegate, cache)
    with file_io.new_input_stream(file_path) as stream:
        data = stream.read()
    conn.send((data, delegate.opens))
    conn.close()


def _worker_write_blocks(worker_id, cache_dir, max_size, block_size, count, payload_len, conn):
    cache = SharedLocalDiskCacheManager(cache_dir, max_size, block_size=block_size)
    for i in range(count):
        key = f"snapshot-{worker_id}-{i}"
        payload = bytes([(worker_id * 31 + i) % 256]) * payload_len
        cache.put_block(key, 0, payload)
        got = cache.get_block(key, 0)
        if got is not None and got != payload:
            conn.send(f"corrupt data for {key}")
            conn.close()
            return
    conn.send(None)
    conn.close()


def _worker_invalidate_paths(cache_dir, max_size, block_size, paths, conn):
    cache = SharedLocalDiskCacheManager(cache_dir, max_size, block_size=block_size)
    file_io = CachingFileIO(_CountingLocalFileIO(), cache)
    file_io.invalidate_cache(paths)
    conn.send(True)
    conn.close()


def _worker_unpickle_read(payload, file_path, conn):
    file_io = pickle.loads(payload)
    with file_io.new_input_stream(file_path) as stream:
        data = stream.read()
    conn.send((
        data,
        file_io._delegate.opens,
        isinstance(file_io._cache, SharedLocalDiskCacheManager),
        file_io._cache._high_priority_pool_ratio,
    ))
    conn.close()


def _worker_put_data_blocks(cache_dir, max_size, block_size, ratio, count, payload_len, conn):
    cache = SharedLocalDiskCacheManager(
        cache_dir, max_size, block_size=block_size, high_priority_pool_ratio=ratio)
    for i in range(count):
        cache.put_block(f"data-{i}.parquet", 0, bytes([i]) * payload_len)
    conn.send(True)
    conn.close()


def _run_in_spawn(target, args):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=target, args=args + (child,))
    proc.start()
    child.close()
    try:
        if not parent.poll(30):
            raise TimeoutError("spawn worker timed out")
        result = parent.recv()
        proc.join(10)
        if proc.exitcode != 0:
            raise AssertionError(f"spawn worker exited with {proc.exitcode}")
        return result
    finally:
        parent.close()
        if proc.is_alive():
            proc.terminate()
        proc.join(10)


class SharedLocalDiskCacheManagerTest(unittest.TestCase):

    def setUp(self):
        self.base_dir = tempfile.mkdtemp()
        self.cache_dir = os.path.join(self.base_dir, "cache")

    def tearDown(self):
        shutil.rmtree(self.base_dir, ignore_errors=True)

    def test_config_validation_and_capacity_mismatch(self):
        with self.assertRaises(ValueError):
            CachingFileIO.create_cache_manager(Options({
                "local-cache.enabled": "true",
                "local-cache.shared": "true",
                "local-cache.max-size": "1kb",
            }))

        with self.assertRaises(ValueError):
            CachingFileIO.create_cache_manager(Options({
                "local-cache.enabled": "true",
                "local-cache.shared": "true",
                "local-cache.dir": self.cache_dir,
            }))

        with self.assertRaises(ValueError):
            SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=0, block_size=64)

        with self.assertRaises(ValueError):
            SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=1024, block_size=0)

        SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=4096, block_size=64)
        with self.assertRaises(ValueError):
            SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=8192, block_size=64)

    def test_rejects_symlink_and_non_directory_root(self):
        if os.name != "posix":
            self.skipTest("symlink permission test is POSIX-only")

        os.makedirs(self.cache_dir, exist_ok=True)
        root = os.path.join(self.cache_dir, SHARED_CACHE_SUBDIR)

        with open(root, "wb") as f:
            f.write(b"not a dir")
        with self.assertRaises(ValueError):
            SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=4096, block_size=64)
        os.unlink(root)

        real_target = os.path.join(self.base_dir, "target")
        os.makedirs(real_target)
        os.symlink(real_target, root)
        with self.assertRaises(ValueError):
            SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=4096, block_size=64)

    def test_posix_root_dir_mode_is_0700(self):
        if os.name != "posix":
            self.skipTest("POSIX permissions only")
        SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=4096, block_size=64)
        root = os.path.join(self.cache_dir, SHARED_CACHE_SUBDIR)
        self.assertEqual(0o700, stat.S_IMODE(os.lstat(root).st_mode))

    def test_cross_process_sharing_hits_disk_cache(self):
        data_path = os.path.join(self.base_dir, "snapshot-1")
        payload = b"shared block payload " * 10
        with open(data_path, "wb") as f:
            f.write(payload)

        data_a, opens_a = _run_in_spawn(
            _worker_read_file, (self.cache_dir, 1024 * 1024, 64, data_path))
        self.assertEqual(payload, data_a)
        self.assertEqual(1, opens_a)

        data_b, opens_b = _run_in_spawn(
            _worker_read_file, (self.cache_dir, 1024 * 1024, 64, data_path))
        self.assertEqual(payload, data_b)
        self.assertEqual(0, opens_b)

    def test_cross_process_concurrent_writes_and_eviction(self):
        payload_len = 128
        encoded_len = HEADER_SIZE + payload_len
        # Fit at most 8 encoded blocks at once.
        max_size = encoded_len * 8
        workers = 4
        count = 15

        ctx = multiprocessing.get_context("spawn")
        procs = []
        conns = []
        for worker_id in range(workers):
            parent, child = ctx.Pipe()
            proc = ctx.Process(
                target=_worker_write_blocks,
                args=(worker_id, self.cache_dir, max_size, 128, count, payload_len, child),
            )
            proc.start()
            child.close()
            procs.append(proc)
            conns.append(parent)

        errors = []
        for proc, conn in zip(procs, conns):
            try:
                self.assertTrue(conn.poll(30), "worker timed out")
                err = conn.recv()
                if err is not None:
                    errors.append(err)
                proc.join(10)
                self.assertEqual(0, proc.exitcode)
            finally:
                conn.close()
                if proc.is_alive():
                    proc.terminate()
                proc.join(10)

        self.assertEqual([], errors)
        actual_bytes = _disk_block_bytes(self.cache_dir)
        self.assertLessEqual(actual_bytes, max_size)
        self.assertGreater(actual_bytes, 0)

        # Verify every surviving block decodes cleanly via a fresh manager.
        reader = SharedLocalDiskCacheManager(self.cache_dir, max_size, block_size=128)
        hits = 0
        for worker_id in range(workers):
            for i in range(count):
                got = reader.get_block(f"snapshot-{worker_id}-{i}", 0)
                if got is not None:
                    expected = bytes([(worker_id * 31 + i) % 256]) * payload_len
                    self.assertEqual(expected, got)
                    hits += 1
        self.assertGreater(hits, 0)

    def test_cross_process_invalidation(self):
        path_a = os.path.join(self.base_dir, "snapshot-1")
        path_b = os.path.join(self.base_dir, "snapshot-2")
        with open(path_a, "wb") as f:
            f.write(b"version-1-a")
        with open(path_b, "wb") as f:
            f.write(b"version-1-b")

        delegate = _CountingLocalFileIO()
        cache = SharedLocalDiskCacheManager(self.cache_dir, 1024 * 1024, block_size=64)
        file_io = CachingFileIO(delegate, cache)

        with file_io.new_input_stream(path_a) as stream:
            self.assertEqual(b"version-1-a", stream.read())
        with file_io.new_input_stream(path_b) as stream:
            self.assertEqual(b"version-1-b", stream.read())
        self.assertEqual(2, delegate.opens)

        with file_io.new_input_stream(path_a) as stream:
            self.assertEqual(b"version-1-a", stream.read())
        self.assertEqual(2, delegate.opens)

        with open(path_a, "wb") as f:
            f.write(b"version-2-a-updated")
        with open(path_b, "wb") as f:
            f.write(b"version-2-b-updated")

        _run_in_spawn(
            _worker_invalidate_paths,
            (self.cache_dir, 1024 * 1024, 64, [path_a, path_b]),
        )

        # Invalidation cleared generation and blocks; process A must reload both.
        self.assertIsNone(cache.get_block(path_a, 0))
        self.assertIsNone(cache.get_block(path_b, 0))
        with file_io.new_input_stream(path_a) as stream:
            self.assertEqual(b"version-2-a-updated", stream.read())
        with file_io.new_input_stream(path_b) as stream:
            self.assertEqual(b"version-2-b-updated", stream.read())
        self.assertEqual(4, delegate.opens)

    def test_crash_recovery_staging_dirty_usage_and_corrupt_block(self):
        cache = SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=512, block_size=64)
        cache.put_block("snapshot-1", 0, b"a" * 100)
        cache.put_block("snapshot-2", 0, b"b" * 100)

        root = os.path.join(self.cache_dir, SHARED_CACHE_SUBDIR)
        orphan = os.path.join(root, "staging", "orphan-file")
        with open(orphan, "wb") as f:
            f.write(b"partial staging payload")

        # Mark dirty with a bogus usage value.
        with open(os.path.join(root, "dirty"), "wb") as f:
            f.write(b"")
        with open(os.path.join(root, "usage"), "wb") as f:
            f.write(b"999999")

        reopened = SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=512, block_size=64)
        self.assertFalse(os.path.exists(orphan))
        self.assertFalse(os.path.exists(os.path.join(root, "dirty")))
        expected_bytes = _disk_block_bytes(self.cache_dir)
        with open(os.path.join(root, "usage"), "r") as f:
            self.assertEqual(expected_bytes, int(f.read().strip()))
        self.assertEqual(b"a" * 100, reopened.get_block("snapshot-1", 0))
        self.assertEqual(b"b" * 100, reopened.get_block("snapshot-2", 0))

        # Corrupt one block file in place; read must fail-open as miss, and re-put heals it.
        block_files = _list_block_files(self.cache_dir)
        self.assertEqual(2, len(block_files))
        target = block_files[0]
        with open(target, "r+b") as f:
            f.seek(-1, os.SEEK_END)
            last = f.read(1)
            f.seek(-1, os.SEEK_END)
            f.write(bytes([last[0] ^ 0xFF]))

        misses = sum(
            1 for key in ("snapshot-1", "snapshot-2")
            if reopened.get_block(key, 0) is None
        )
        self.assertEqual(1, misses)

        reopened.put_block("snapshot-1", 0, b"a" * 100)
        reopened.put_block("snapshot-2", 0, b"b" * 100)
        self.assertEqual(b"a" * 100, reopened.get_block("snapshot-1", 0))
        self.assertEqual(b"b" * 100, reopened.get_block("snapshot-2", 0))

    def test_pickle_restore_preserves_shared_disk_cache(self):
        data_path = os.path.join(self.base_dir, "snapshot-1")
        with open(data_path, "wb") as f:
            f.write(b"pickled shared data")

        cache = SharedLocalDiskCacheManager(
            self.cache_dir, 1024 * 1024, block_size=64, high_priority_pool_ratio=0.4)
        file_io = CachingFileIO(_CountingLocalFileIO(), cache)
        with file_io.new_input_stream(data_path) as stream:
            self.assertEqual(b"pickled shared data", stream.read())
        self.assertEqual(1, file_io._delegate.opens)

        payload = pickle.dumps(CachingFileIO(_CountingLocalFileIO(), cache))
        data, opens, is_shared, ratio = _run_in_spawn(_worker_unpickle_read, (payload, data_path))
        self.assertTrue(is_shared)
        self.assertEqual(0.4, ratio)
        self.assertEqual(b"pickled shared data", data)
        self.assertEqual(0, opens)

    def test_high_priority_pool_ratio_mismatch_rejected(self):
        SharedLocalDiskCacheManager(
            self.cache_dir, max_size_bytes=4096, block_size=64, high_priority_pool_ratio=0.25)
        with self.assertRaises(ValueError):
            SharedLocalDiskCacheManager(
                self.cache_dir, max_size_bytes=4096, block_size=64, high_priority_pool_ratio=0.5)

    def test_high_priority_pool_eviction_cross_process(self):
        payload_len = 64
        encoded_len = HEADER_SIZE + payload_len
        max_size = encoded_len * 6
        for ratio, expect_meta_kept in ((0.5, True), (0.0, False)):
            with self.subTest(ratio=ratio):
                cache_dir = os.path.join(self.base_dir, f"ratio-{ratio}")
                cache = SharedLocalDiskCacheManager(
                    cache_dir, max_size, block_size=64, high_priority_pool_ratio=ratio)
                cache.put_block("snapshot-1", 0, b"m" * payload_len)
                cache.put_block("global-index-1.index", 0, b"g" * payload_len)
                # Ensure high-priority blocks are older than incoming data blocks.
                gen = cache._read_generation()
                for key in ("snapshot-1", "global-index-1.index"):
                    os.utime(cache._block_path(gen, key, 0), (1000, 1000))

                _run_in_spawn(
                    _worker_put_data_blocks,
                    (cache_dir, max_size, 64, ratio, 6, payload_len),
                )

                self.assertLessEqual(_disk_block_bytes(cache_dir), max_size)
                if expect_meta_kept:
                    self.assertEqual(b"m" * payload_len, cache.get_block("snapshot-1", 0))
                    self.assertEqual(
                        b"g" * payload_len, cache.get_block("global-index-1.index", 0))
                    self.assertIsNone(cache.get_block("data-0.parquet", 0))
                    self.assertIsNone(cache.get_block("data-1.parquet", 0))
                else:
                    self.assertIsNone(cache.get_block("snapshot-1", 0))
                    self.assertIsNone(cache.get_block("global-index-1.index", 0))
                    self.assertEqual(bytes([5]) * payload_len, cache.get_block("data-5.parquet", 0))

    def test_mutation_pending_causes_miss_and_noop(self):
        cache = SharedLocalDiskCacheManager(self.cache_dir, 4096, block_size=64)
        cache.put_block("snapshot-1", 0, b"before")
        root = os.path.join(self.cache_dir, SHARED_CACHE_SUBDIR)
        marker = os.path.join(root, "mutation-pending")
        with open(marker, "wb") as f:
            f.write(b"")
        try:
            self.assertIsNone(cache.get_block("snapshot-1", 0))
            cache.put_block("snapshot-2", 0, b"during")
        finally:
            os.unlink(marker)

        self.assertEqual(b"before", cache.get_block("snapshot-1", 0))
        self.assertIsNone(cache.get_block("snapshot-2", 0))

    def test_isolation_from_private_and_rust_shared_cache(self):
        rust_dir = os.path.join(self.cache_dir, "paimon-shared-local-cache-v1")
        os.makedirs(rust_dir)
        rust_sentinel = os.path.join(rust_dir, "sentinel")
        with open(rust_sentinel, "wb") as f:
            f.write(b"rust-data")

        private = LocalDiskCacheManager(self.cache_dir, max_size_bytes=4096, block_size=64)
        shared = SharedLocalDiskCacheManager(self.cache_dir, max_size_bytes=4096, block_size=64)

        private.put_block("snapshot-1", 0, b"private-value")
        shared.put_block("snapshot-1", 0, b"shared-value")

        self.assertEqual(b"private-value", private.get_block("snapshot-1", 0))
        self.assertEqual(b"shared-value", shared.get_block("snapshot-1", 0))

        shared.invalidate("snapshot-1")
        self.assertIsNone(shared.get_block("snapshot-1", 0))
        self.assertEqual(b"private-value", private.get_block("snapshot-1", 0))
        with open(rust_sentinel, "rb") as f:
            self.assertEqual(b"rust-data", f.read())

        private.invalidate("snapshot-1")
        shared.put_block("snapshot-1", 0, b"shared-value-2")
        self.assertIsNone(private.get_block("snapshot-1", 0))
        self.assertEqual(b"shared-value-2", shared.get_block("snapshot-1", 0))
        with open(rust_sentinel, "rb") as f:
            self.assertEqual(b"rust-data", f.read())


if __name__ == "__main__":
    unittest.main()
