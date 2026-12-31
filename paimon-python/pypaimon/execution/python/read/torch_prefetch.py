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

"""Read disjoint Python split groups and detach reusable rows before queueing."""

import queue
import sys
import threading

from pypaimon.common.read_support import close_read_source


def prefetch_rows(dataset, splits):
    done_tag, row_tag, error_tag = range(3)
    n = min(dataset.prefetch_concurrency, len(splits))
    if n == 0:
        return
    split_groups = [splits[i::n] for i in range(n)]

    q = queue.Queue(maxsize=512)
    stop = threading.Event()

    def put_item(tag: int, payload):
        while not stop.is_set():
            try:
                # A full queue must not hold a cancelled producer longer than
                # the join budget. Poll cancellation even when the configured
                # queue timeout is much longer than that budget.
                q.put((tag, payload), timeout=0.1)
                return True
            except queue.Full:
                continue
        return False

    def producer(split_group):
        try:
            source = dataset.table_read.to_iterator(split_group)
            try:
                for offset_row in source:
                    if stop.is_set():
                        break
                    row_dict = dataset._row_to_dict(offset_row)
                    if not put_item(row_tag, row_dict):
                        break
            finally:
                close_read_source(source, sys.exc_info()[1])
            put_item(done_tag, None)
        except Exception as e:
            put_item(error_tag, e)

    threads = [threading.Thread(target=producer, args=(split_groups[i],), daemon=True)
               for i in range(n)]
    for t in threads:
        t.start()

    try:
        done = 0
        while done < n:
            try:
                tag, payload = q.get(timeout=300)
            except queue.Empty:
                if stop.is_set():
                    break
                continue
            if tag == done_tag:
                done += 1
            elif tag == error_tag:
                raise payload
            else:
                yield payload
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=5)
