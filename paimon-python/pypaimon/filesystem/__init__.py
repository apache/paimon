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

"""Public PVFS entry point and compatibility imports for Python filesystem implementations."""


def _legacy_import(name, module):
    import sys
    from importlib import import_module

    # Python 3.6 predates module __getattr__.
    if sys.version_info < (3, 7):
        sys.modules[name] = import_module(module)

    def resolve(name):
        if name == '__all__':
            return [key for key in vars(import_module(module)) if not key.startswith('_')]
        if name.startswith('__'):
            raise AttributeError(name)
        return getattr(import_module(module), name)

    return resolve
