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

import shutil
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import pandas
from parameterized import parameterized

from pypaimon import PaimonVirtualFileSystem
from pypaimon.api.api_response import ConfigResponse
from pypaimon.api.auth import BearTokenAuthProvider
from pypaimon.api.client import AlreadyExistsException
from pypaimon.tests.rest.api_test import RESTCatalogServer


class PVFSTest(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="unittest_")
        self.temp_path = Path(self.temp_dir)
        # Create config
        config = ConfigResponse(defaults={"prefix": "mock-test"})

        # Create server
        self.data_path = self.temp_dir
        self.catalog = 'test_warehouse'
        self.token = str(uuid.uuid4())
        # Create server
        self.server = RESTCatalogServer(
            data_path=self.data_path,
            auth_provider=BearTokenAuthProvider(self.token),
            config=config,
            warehouse=self.catalog)
        self.server.start()
        print(f"Server started at: {self.server.get_url()}")
        print(f"create: {self.temp_path}")
        options = {
            'uri': f"http://localhost:{self.server.port}",
            'warehouse': 'test_warehouse',
            'dlf.region': 'cn-hangzhou',
            "token.provider": "bear",
            'token': self.token,
            'cache-enabled': True
        }
        self.pvfs = PaimonVirtualFileSystem(options)
        self.database = 'test_database'
        self.table = 'test_table'
        self.test_databases = {
            self.database: self.server.mock_database(self.database, {"k1": "v1", "k2": "v2"}),
        }

    def tearDown(self):
        if self.temp_path.exists():
            shutil.rmtree(self.temp_path)
            print(f"clean: {self.temp_path}")
        if self.server is not None:
            self.server.shutdown()
            print("Server stopped")

    def _create_parquet_file(self, database: str, table: str, data_file_name: str):
        fs = self.pvfs
        path = f'pvfs://{self.catalog}/{database}/{table}/{data_file_name}'
        fs.mkdir(f'pvfs://{self.catalog}/{database}/{table}')
        print(fs.ls(f'pvfs://{self.catalog}/{database}/{table}'))
        fs.touch(path)
        print(fs.ls(path))
        self.assertEqual(fs.exists(f'pvfs://{self.catalog}/{database}/{table}'), True)
        self.assertEqual(fs.exists(path), True)
        data = {
            'id': [1, 2, 3, 4, 5],
            'name': ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'],
        }

        df = pandas.DataFrame(data)

        df.to_parquet(
            f'{self.data_path}/{self.catalog}/{database}/{table}/{data_file_name}',
            engine='pyarrow', index=False
        )

    def test_arrow(self):
        import pyarrow.parquet as pq
        fs = self.pvfs
        database = 'arrow_db'
        table = 'test_table'
        data_file_name = 'a.parquet'
        self._create_parquet_file(database, table, data_file_name)
        path = f'pvfs://{self.catalog}/{database}/{table}/{data_file_name}'
        dataset = pq.ParquetDataset(path, filesystem=fs)
        table = dataset.read()
        first_row = table.slice(0, 1).to_pydict()
        print(f"first_row: {first_row}")
        df = table.to_pandas()
        self.assertEqual(len(df), 5)

    def test_ray(self):
        import ray
        if not ray.is_initialized():
            ray.init(ignore_reinit_error=True)
        fs = self.pvfs
        database = 'ray_db'
        table = 'test_table'
        data_file_name = 'a.parquet'
        self._create_parquet_file(database, table, data_file_name)
        path = f'pvfs://{self.catalog}/{database}/{table}/{data_file_name}'
        ds = ray.data.read_parquet(filesystem=fs, paths=path)
        print(ds.count())
        self.assertEqual(ds.count(), 5)

    def test_glob_table_files(self):
        root = f"pvfs://{self.catalog}/{self.database}/{self.table}"
        self.pvfs.mkdir(root)
        directory = self.temp_path / self.catalog / self.database / self.table
        for name in ('a.csv', 'b.csv', 'other.txt'):
            (directory / name).write_bytes(name.encode())

        expected = [self.pvfs._strip_protocol(f"{root}/{name}") for name in ('a.csv', 'b.csv')]
        self.assertEqual(self.pvfs.glob(f"{root}/*.csv"), expected)
        details = self.pvfs.glob(f"{root}/[ab].csv", detail=True)
        self.assertEqual(sorted(details), expected)
        self.assertEqual([details[path]['name'] for path in expected], [f"{root}/a.csv", f"{root}/b.csv"])
        self.assertEqual(self.pvfs.glob(f"{root}/*.json"), [])
        self.assertEqual(self.pvfs.cat(f"{root}/*.csv"),
                         {expected[0]: b'a.csv', expected[1]: b'b.csv'})
        self.assertEqual(self.pvfs.cat(f"{root}/a.csv"), b'a.csv')

    def test_walk_literal_brackets(self):
        root = f"pvfs://{self.catalog}/{self.database}/{self.table}"
        self.pvfs.mkdir(root)
        directory = self.temp_path / self.catalog / self.database / self.table / 'partition[2026]'
        directory.mkdir()
        (directory / 'data.csv').write_bytes(b'data')
        paths = [path for path, _, _ in self.pvfs.walk(root)]
        self.assertIn(f"{self.catalog}/{self.database}/{self.table}/partition[2026]", paths)

    def test_makedirs_database(self):
        catalog_path = f"pvfs://{self.catalog}"
        path = f"{catalog_path}/analytics"
        databases = set(self.pvfs.ls(catalog_path, detail=False))
        self.pvfs.makedirs(path)
        self.assertEqual(set(self.pvfs.ls(catalog_path, detail=False)), databases | {path})

        self.pvfs.makedirs(path, exist_ok=True)
        with self.assertRaises(AlreadyExistsException):
            self.pvfs.makedirs(path, exist_ok=False)

    @parameterized.expand([(True,), (False,)])
    def test_drop_table(self, cache_enabled):
        options = dict(self.pvfs.options.to_map())
        options['cache-enabled'] = cache_enabled
        fs = PaimonVirtualFileSystem(options, skip_instance_cache=True)
        database = f"pvfs://{self.catalog}/{self.database}"
        path = f"{database}/{self.table}"
        fs.mkdir(path)
        self.assertTrue(fs.exists(path))
        self.assertTrue(fs.rm(path, recursive=True))
        self.assertNotIn(path, fs.ls(database, detail=False))
        self.assertFalse(fs.exists(path))

    def test_rmdir_empty_table(self):
        path = f"pvfs://{self.catalog}/{self.database}/{self.table}"
        self.pvfs.mkdir(path)
        self.assertTrue(self.pvfs.exists(path))
        # The test server creates a schema directory even for object tables.
        with patch.object(self.pvfs, 'ls', return_value=[]):
            self.assertTrue(self.pvfs.rmdir(path))
        self.assertFalse(self.pvfs.exists(path))

    @parameterized.expand([(True,), (False,)])
    def test_drop_database(self, cache_enabled):
        options = dict(self.pvfs.options.to_map())
        options['cache-enabled'] = cache_enabled
        fs = PaimonVirtualFileSystem(options, skip_instance_cache=True)
        database = f"pvfs://{self.catalog}/{self.database}"
        tables = [f"{database}/first", f"{database}/second"]
        for path in tables:
            fs.mkdir(path)
            self.assertTrue(fs.exists(path))

        self.assertTrue(fs.rm(database, recursive=True))
        self.assertFalse(fs.exists(database))
        for path in tables:
            self.assertFalse(fs.exists(path))

    def test_rmdir_database_with_cached_table(self):
        database = f"pvfs://{self.catalog}/{self.database}"
        table = f"{database}/{self.table}"
        self.pvfs.mkdir(table)
        self.assertTrue(self.pvfs.exists(table))

        other = PaimonVirtualFileSystem(self.pvfs.options, skip_instance_cache=True)
        other.rm(table)
        self.assertTrue(self.pvfs.rmdir(database))
        self.assertFalse(self.pvfs.exists(table))

    def test_api(self):
        nested_dir = self.temp_path / self.database / self.table
        nested_dir.mkdir(parents=True)
        data_file_name = 'a.parquet'
        self._create_parquet_file(self.database, self.table, data_file_name)
        database_dirs = self.pvfs.ls(f"pvfs://{self.catalog}", detail=False)
        expect_database_dirs = set(map(
            lambda x: self.pvfs._convert_database_virtual_path(self.catalog, x),
            list(self.test_databases.keys())
        ))
        self.assertSetEqual(set(database_dirs), expect_database_dirs)
        table_dirs = self.pvfs.ls(f"pvfs://{self.catalog}/{self.database}", detail=False)
        expect_table_dirs = set(map(
            lambda x: self.pvfs._convert_table_virtual_path(self.catalog, self.database, x),
            [self.table]
        ))
        self.assertSetEqual(set(table_dirs), expect_table_dirs)
        database_virtual_path = f"pvfs://{self.catalog}/{self.database}"
        self.assertEqual(database_virtual_path, self.pvfs.info(database_virtual_path).get('name'))

        database_virtual_path_with_endpoint = f"pvfs://{self.catalog}.localhost:{self.server.port}/{self.database}"
        self.assertEqual(database_virtual_path, self.pvfs.info(database_virtual_path_with_endpoint).get('name'))

        self.assertEqual(True, self.pvfs.exists(database_virtual_path))
        table_virtual_path = f"pvfs://{self.catalog}/{self.database}/{self.table}"
        self.assertEqual(table_virtual_path, self.pvfs.info(table_virtual_path).get('name'))
        self.assertEqual(True, self.pvfs.exists(database_virtual_path))
        user_dirs = self.pvfs.ls(f"pvfs://{self.catalog}/{self.database}/{self.table}", detail=False)
        self.assertSetEqual(set(user_dirs), {f'pvfs://{self.catalog}/{self.database}/{self.table}/{data_file_name}',
                                             f'pvfs://{self.catalog}/{self.database}/{self.table}/schema'})

        data_file_name = 'data.txt'
        data_file_path = f'pvfs://{self.catalog}/{self.database}/{self.table}/{data_file_name}'
        self.pvfs.touch(data_file_path)
        content = 'Hello World'
        date_file_virtual_path = f'pvfs://{self.catalog}/{self.database}/{self.table}/{data_file_name}'
        data_file_name = 'data_2.txt'
        date_file_new_virtual_path = f'pvfs://{self.catalog}/{self.database}/{self.table}/{data_file_name}'
        self.pvfs.cp(date_file_virtual_path, date_file_new_virtual_path)
        self.assertEqual(True, self.pvfs.exists(date_file_virtual_path))
        self.assertEqual(True, self.pvfs.exists(date_file_new_virtual_path))

        data_file_mv_virtual_path = f'pvfs://{self.catalog}/{self.database}/{self.table}/mv.txt'
        self.pvfs.mv(date_file_virtual_path, data_file_mv_virtual_path)
        self.assertEqual(False, self.pvfs.exists(date_file_virtual_path))
        self.assertEqual(True, self.pvfs.exists(data_file_mv_virtual_path))

        mv_source_table_path = f'pvfs://{self.catalog}/{self.database}/mv_table1'
        mv_des_table_path = f'pvfs://{self.catalog}/{self.database}/des_table1'
        self.pvfs.mkdir(mv_source_table_path)
        self.assertTrue(self.pvfs.exists(mv_source_table_path))
        self.assertFalse(self.pvfs.exists(mv_des_table_path))
        self.pvfs.mv(mv_source_table_path, mv_des_table_path)
        self.assertFalse(self.pvfs.exists(mv_source_table_path))
        self.assertTrue(self.pvfs.exists(mv_des_table_path))

        with self.pvfs.open(date_file_new_virtual_path, 'w') as w:
            w.write(content)

        with self.pvfs.open(date_file_new_virtual_path, 'r', encoding='utf-8') as file:
            lines = file.readlines()
            self.assertListEqual([content], lines)

        database_new_virtual_path = f"pvfs://{self.catalog}/new_db"
        self.assertEqual(False, self.pvfs.exists(database_new_virtual_path))
        self.pvfs.mkdir(database_new_virtual_path)
        self.assertEqual(True, self.pvfs.exists(database_new_virtual_path))

        table_data_new_virtual_path = f"pvfs://{self.catalog}/{self.database}/new_table/data.txt"
        self.assertEqual(False, self.pvfs.exists(table_data_new_virtual_path))
        self.pvfs.mkdir(table_data_new_virtual_path)
        self.assertEqual(True, self.pvfs.exists(table_data_new_virtual_path))
        self.pvfs.makedirs(table_data_new_virtual_path)
        self.assertEqual(True, self.pvfs.exists(table_data_new_virtual_path))
        self.assertTrue(self.pvfs.created(table_data_new_virtual_path) is not None)
        self.assertTrue(self.pvfs.modified(table_data_new_virtual_path) is not None)
        self.assertEqual('Hello World', self.pvfs.cat_file(date_file_new_virtual_path).decode('utf-8'))

    def test_path_traversal_rejected_in_extract(self):
        """Paths containing '..' components must be rejected at parse time."""
        traversal_paths = [
            f'pvfs://{self.catalog}/{self.database}/{self.table}/../other_table/secret.parquet',
            f'pvfs://{self.catalog}/{self.database}/{self.table}/../../other_db/t/data',
            f'pvfs://{self.catalog}/{self.database}/{self.table}/../../../etc/passwd',
            f'pvfs://{self.catalog}/../{self.database}/{self.table}',
        ]
        for path in traversal_paths:
            with self.assertRaises(ValueError, msg=f"Should reject: {path}"):
                self.pvfs._extract_pvfs_identifier(path)

    def test_path_traversal_rejected_in_get_actual_path(self):
        """Even if '..' reaches get_actual_path, boundary check must block it."""
        from pypaimon.filesystem.pvfs import PVFSTableIdentifier
        identifier = PVFSTableIdentifier(
            endpoint="http://localhost",
            catalog="cat",
            database="db",
            table="tbl",
            sub_path="../../other_table/secret.parquet"
        )
        with self.assertRaises(ValueError):
            identifier.get_actual_path("/warehouse/cat/db/tbl")

    def test_null_byte_rejected(self):
        """Null bytes in path components must be rejected."""
        path = f'pvfs://{self.catalog}/{self.database}/{self.table}/file\x00.parquet'
        with self.assertRaises(ValueError):
            self.pvfs._extract_pvfs_identifier(path)

    def test_legitimate_subpaths_allowed(self):
        """Normal sub-paths without traversal must still work."""
        from pypaimon.filesystem.pvfs import PVFSTableIdentifier
        identifier = PVFSTableIdentifier(
            endpoint="http://localhost",
            catalog="cat",
            database="db",
            table="tbl",
            sub_path="partition=1/bucket-0/data.parquet"
        )
        result = identifier.get_actual_path("/warehouse/cat/db/tbl")
        self.assertEqual(result, "/warehouse/cat/db/tbl/partition=1/bucket-0/data.parquet")
