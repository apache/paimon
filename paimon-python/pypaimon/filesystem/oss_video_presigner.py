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

"""Materialize frame-bounded MP4s using OSS multipart range copies."""

import logging
import re
import uuid
from urllib.parse import urlsplit

from pypaimon.filesystem.oss_blob_presigner import (
    _validate_presigned_url, _validate_range, _validate_table_root, _validity_seconds,
)

LOG = logging.getLogger(__name__)
PART_BYTES = 256 * 1024 * 1024


def _copy_parts(target, key, src_bucket, src_key, etag, plan, encryption):
    """Upload the small header. The encoded packets never pass through the worker."""
    from oss2.models import PartInfo

    headers = {**encryption, "Content-Type": "video/mp4", "x-oss-object-acl": "private"}
    upload_id = target.init_multipart_upload(key, headers=headers).upload_id
    parts = []
    try:
        if plan.header:
            response = target.upload_part(key, upload_id, 1, plan.header)
            parts.append(PartInfo(1, response.etag))
        stop = plan.offset + plan.length
        for pos in range(plan.offset, stop, PART_BYTES):
            part = len(parts) + 1
            response = target.upload_part_copy(
                src_bucket,
                src_key,
                (pos, min(stop, pos + PART_BYTES) - 1),
                key,
                upload_id,
                part,
                headers={"x-oss-copy-source-if-match": etag},
            )
            parts.append(PartInfo(part, response.etag))
        target.complete_multipart_upload(
            key, upload_id, parts, headers={"x-oss-forbid-overwrite": "true"}
        )
    except BaseException:
        try:
            target.abort_multipart_upload(key, upload_id)
        except Exception:  # noqa: BLE001 - preserve the copy failure
            LOG.warning("Could not cancel the multipart upload")
        raise


def _destination(prefix, src_bucket, source_key):
    if prefix is None:
        return src_bucket, source_key[:source_key.rfind('/') + 1]
    dest = urlsplit(prefix)
    if (dest.scheme != "oss" or not re.fullmatch("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", dest.netloc)
            or not dest.path.strip("/") or dest.query or dest.fragment
            or ".." in dest.path.split("/")):
        raise ValueError("Expected a private oss://bucket/staging-prefix directory.")
    return dest.netloc, dest.path.strip("/") + "/"


def _signed_get(target, key, seconds, internal):
    import oss2

    region = target.region
    if not region or not re.fullmatch(r"[a-z0-9-]+", region):
        raise ValueError("Set a valid fs.oss.region to sign video URLs.")
    suffix = "-internal" if internal else ""
    endpoint = "https://oss-{}{}.aliyuncs.com".format(region, suffix)
    signer = oss2.Bucket(target.auth, endpoint, target.bucket_name,
                         session=target.session, region=region)
    url = signer.sign_url("GET", key, seconds, slash_safe=True)
    _validate_presigned_url(signer, url, key)
    return url


def presign_video(file_io, clip, validity, *, staging_prefix, internal,
                  width, height, has_security_token):
    """Sign only a new private MP4. Do not reuse URLs across readers."""
    import oss2

    d = clip.first_frame
    uri = _validate_table_root(clip.table_root, d).geturl()
    source_bucket = file_io._extract_oss_bucket(uri)
    source_key = file_io._extract_oss_object_key(uri)
    seconds = _validity_seconds(validity, has_security_token)
    bucket_name, prefix = _destination(staging_prefix, source_bucket, source_key)
    key = prefix + "_videourl_" + uuid.uuid4().hex + ".mp4"

    def cleanup():
        delete_session = oss2.Session()
        try:
            file_io._create_oss_bucket(delete_session, bucket_name).delete_object(key)
        except Exception:
            LOG.warning("Video cleanup failed. Check the staging prefix lifecycle.")
        finally:
            delete_session.session.close()

    session = oss2.Session()
    try:
        src = file_io._create_oss_bucket(session, source_bucket)
        dest = file_io._create_oss_bucket(session, bucket_name)
        head = src.head_object(source_key)
        _validate_range(d, head.content_length)
        etag = head.headers.get("ETag")
        if not etag:
            raise OSError("Missing source ETag for video range copy.")
        plan = clip.plan(width=width, height=height)
        if plan.offset < d.offset or plan.length <= 0 or plan.offset + plan.length > d.offset + d.length:
            raise ValueError("Copy plan is outside the video payload.")
        _copy_parts(dest, key, source_bucket, source_key, etag, plan, file_io._sse_headers())
        try:
            result = dest.head_object(key)
            if (result.content_length != len(plan.header) + plan.length
                    or result.content_type != "video/mp4"):
                raise OSError("Temporary video size or type mismatch.")
            url = _signed_get(dest, key, seconds, internal)
            return url, cleanup, plan
        except BaseException:
            cleanup()
            raise
    finally:
        session.session.close()
