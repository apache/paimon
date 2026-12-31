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

"""Data and index path settings shared by the path factory and partition readers."""

from pypaimon.common.options.config_option import ConfigOption


DATA_FILE_PATH_DIRECTORY: ConfigOption[str] = ConfigOption(
    "data-file.path-directory", str,
    description="Specify the path directory of data files.")

INDEX_FILE_IN_DATA_FILE_DIR: ConfigOption[bool] = ConfigOption(
    "index-file-in-data-file-dir", bool, default_value=False,
    description="Whether to store bucket index files in the data file directory.")

PARTITION_DEFAULT_NAME: ConfigOption[str] = ConfigOption(
    "partition.default-name", str, default_value="__DEFAULT_PARTITION__",
    description="The default partition name in case the dynamic partition column value is null/empty string.")

PARTITION_GENERATE_LEGACY_NAME: ConfigOption[bool] = ConfigOption(
    "partition.legacy-name", bool, default_value=True,
    description="Use legacy Java toString partition names; otherwise use casts to string.")
