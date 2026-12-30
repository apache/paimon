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

"""Table directories and index locations shared by both execution backends."""

from typing import Tuple

from pypaimon.common.options.options import Options
from pypaimon.utils import path_options
from pypaimon.utils.path import resolve_path, to_file_io_path


class TablePaths:
    def __init__(self, root, options: Options):
        self._root = str(root).rstrip('/')
        self.data_file_path_directory = options.get(path_options.DATA_FILE_PATH_DIRECTORY)
        if self.data_file_path_directory == '':
            raise ValueError('data-file.path-directory must not be empty')
        self.index_file_in_data_file_dir = options.get(path_options.INDEX_FILE_IN_DATA_FILE_DIR)

    def root(self) -> str:
        return self._root

    def manifest_path(self) -> str:
        return f"{self._root}/manifest"

    def index_path(self) -> str:
        return f"{self._root}/index"

    def statistics_path(self) -> str:
        return f"{self._root}/statistics"

    def data_file_path(self) -> str:
        path = resolve_path(self._root, self.data_file_path_directory)
        return to_file_io_path(path) if self.data_file_path_directory is not None else path

    def relative_bucket_path(self, partition: Tuple, bucket: int) -> str:
        raise NotImplementedError

    def bucket_path(self, partition: Tuple, bucket: int) -> str:
        raise NotImplementedError

    def index_file_path(self, index_file) -> str:
        return index_file.external_path or f"{self.index_path()}/{index_file.file_name}"

    def bucket_index_directory(self, partition: Tuple, bucket: int) -> str:
        if self.index_file_in_data_file_dir:
            return to_file_io_path(self.bucket_path(partition, bucket))
        return self.index_path()

    def bucket_index_path(self, partition: Tuple, bucket: int, index_file) -> str:
        if not self.index_file_in_data_file_dir:
            return self.index_file_path(index_file)
        if index_file.external_path:
            return to_file_io_path(index_file.external_path)
        directory = self.bucket_index_directory(partition, bucket)
        return to_file_io_path(f"{directory}/{index_file.file_name}")
