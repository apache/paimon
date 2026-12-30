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

"""Select a Python FileIO for a path and its catalog options."""

import logging
import os
from urllib.parse import urlparse

from pypaimon.common.file_io import _is_local_path
from pypaimon.common.options import Options
from pypaimon.execution.python.common.options import CatalogOptions


def create_file_io(path, catalog_options):
    opts = catalog_options or Options({})
    if opts.get(CatalogOptions.RESOLVING_FILE_IO_ENABLED):
        from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO
        return ResolvingFileIO(opts)

    uri = urlparse(path)
    scheme = uri.scheme

    if _is_local_path(path):
        from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
        return LocalFileIO(path, catalog_options)

    if scheme in ("hdfs", "viewfs"):
        from pypaimon.execution.python.common.options import HdfsOptions
        impl_source = "hdfs.client.impl option"
        # Treat an empty option value the same as "unset" so callers can
        # blank it out (common in templated configs) without tripping
        # the unsupported-impl branch.
        impl_value = opts.to_map().get(HdfsOptions.HDFS_CLIENT_IMPL.key())
        if not impl_value:
            impl_value = os.environ.get("PYPAIMON_HDFS_IMPL")
            impl_source = "PYPAIMON_HDFS_IMPL env var"
        if not impl_value:
            impl_value = HdfsOptions.HDFS_CLIENT_IMPL.default_value()
            impl_source = "default"
        impl = impl_value.lower()
        if impl == "native":
            try:
                from pypaimon.execution.python.filesystem.hdfs_native_file_io import \
                    HdfsNativeFileIO
                return HdfsNativeFileIO(path, opts)
            except (ImportError, RuntimeError) as e:
                fallback = opts.get(HdfsOptions.HDFS_CLIENT_FALLBACK_TO_PYARROW)
                if not fallback:
                    raise
                logging.getLogger(__name__).warning(
                    "Native HDFS backend init failed, falling back to "
                    "pyarrow: %s", e,
                )
        elif impl != "pyarrow":
            raise ValueError(
                f"Unsupported hdfs.client.impl '{impl_value}' "
                f"(from {impl_source}). Supported: 'native', 'pyarrow'."
            )

    if scheme == "oss":
        from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
        return OssFileIO(path, opts)

    from pypaimon.execution.python.filesystem.pyarrow_file_io import PyArrowFileIO
    return PyArrowFileIO(path, opts)
