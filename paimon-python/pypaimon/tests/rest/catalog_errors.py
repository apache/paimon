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

from contextlib import contextmanager

import pytest


@contextmanager
def raises_catalog_error(catalog, python_error, status, **kwargs):
    """Check the Python exception or the status returned by the Rust catalog."""
    from pypaimon.catalog.rust_catalog import RustCatalog

    if isinstance(catalog, RustCatalog):
        from pypaimon_rust.datafusion import CatalogError
        with pytest.raises(CatalogError, **kwargs) as error:
            yield error
        assert error.value.code == status
    else:
        with pytest.raises(python_error, **kwargs) as error:
            yield error
