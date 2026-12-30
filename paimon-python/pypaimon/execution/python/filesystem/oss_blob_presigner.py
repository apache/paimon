# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Materialize OSS BLOB ranges and create temporary GET URLs."""

import hashlib
import logging
import posixpath
import re
import uuid
from contextlib import closing
from datetime import timedelta
from functools import partial
from urllib.parse import unquote, urlparse, urlsplit

from pypaimon.common.uri_utils import normalize_uri_path, table_relative_path


_LOGGER = logging.getLogger(__name__)

_BLOB_FINGERPRINT_METADATA = "paimon-blob-descriptor-sha256"
_BLOB_FINGERPRINT_HEADER = "x-oss-meta-" + _BLOB_FINGERPRINT_METADATA
_UPLOAD_HEADER = "x-oss-meta-paimon-blob-upload-id"
_BLOB_CONTENT_TYPE = "application/octet-stream"
_BLOB_COPY_MIN_PART_SIZE = 100 * 1024 * 1024
_MAX_MULTIPART_UPLOAD_PARTS = 10_000


def create_presigned_url(
        bucket, table_root, descriptor, validity, sse_headers=None,
        has_security_token=False, *, endpoint=None) -> str:
    """Create a presigned URL with the same object layout as Java Paimon."""
    configured = urlsplit(bucket.endpoint)
    if configured.scheme.lower() != "https" or not configured.hostname:
        raise ValueError("OSS BLOB presigning requires an HTTPS endpoint.")
    signer = _signing_bucket(bucket, endpoint)
    validity_seconds = _validity_seconds(validity, has_security_token)
    source_key = _source_key(table_root, descriptor)
    sse_headers = dict(sse_headers or {})
    fingerprint = hashlib.sha256(descriptor.serialize()).hexdigest()
    parent_end = source_key.rfind('/') + 1
    target_key = source_key[:parent_end] + "_bloburl_" + fingerprint

    try:
        target = _head_object_if_exists(bucket, target_key)
        if not _matches(
                target, descriptor.length, fingerprint, sse_headers):
            source_metadata = bucket.head_object(source_key)
            _validate_range(descriptor, source_metadata.content_length)
            headers = dict(sse_headers)
            headers.update({
                'Content-Type': _BLOB_CONTENT_TYPE,
                _BLOB_FINGERPRINT_HEADER: fingerprint,
            })
            _materialize(bucket, source_key, target_key, descriptor, headers)
            target = bucket.head_object(target_key)
            if not _matches(
                    target, descriptor.length, fingerprint, sse_headers):
                raise OSError(
                    "Materialized blob object metadata does not match "
                    "descriptor.")

        return _signed_get(signer, target_key, validity_seconds)
    except (OSError, ValueError):
        raise
    except Exception as error:
        raise OSError("Failed to create blob presigned URL.") from error


def _validity_seconds(validity, has_security_token=False) -> int:
    if not isinstance(validity, timedelta):
        raise TypeError(
            "Blob presigned URL validity must be datetime.timedelta.")
    if validity <= timedelta(0) or validity.microseconds != 0:
        raise ValueError(
            "Blob presigned URL validity must be positive whole seconds.")
    seconds = validity.days * 24 * 60 * 60 + validity.seconds
    maximum = 43200 if has_security_token else 604800
    if seconds > maximum:
        raise ValueError(
            "OSS V4 presigned URL validity must not exceed {} seconds."
            .format(maximum))
    return seconds


def _validate_table_root(table_root, descriptor):
    root = urlparse(str(table_root))
    blob = urlparse(descriptor.uri)
    relative_path = table_relative_path(table_root, descriptor.uri)
    return blob._replace(
        path=posixpath.join(normalize_uri_path(root.path), relative_path))


def _source_key(table_root, descriptor):
    from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
    source = _validate_table_root(table_root, descriptor)
    key = OssFileIO._extract_oss_object_key(source.geturl())
    if not key:
        raise ValueError("Blob descriptor URI must contain an OSS object key.")
    return key


def _head_object_if_exists(bucket, key):
    try:
        return bucket.head_object(key)
    except Exception as error:
        if getattr(error, 'code', None) in ('NoSuchKey', 'NoSuchObject'):
            return None
        raise


def _matches(metadata, length, fingerprint, sse_headers) -> bool:
    if metadata is None:
        return False
    headers = getattr(metadata, 'headers', {}) or {}
    metadata_fingerprint = next(
        (value for key, value in headers.items()
         if key.lower() == _BLOB_FINGERPRINT_HEADER),
        None,
    )
    return (
        metadata.content_length == length
        and metadata.content_type == _BLOB_CONTENT_TYPE
        and metadata_fingerprint == fingerprint
        and _matches_sse_headers(headers, sse_headers)
    )


def _matches_sse_headers(actual_headers, expected_headers) -> bool:
    if not expected_headers:
        return True
    actual = {
        str(key).lower(): value
        for key, value in actual_headers.items()
    }
    case_insensitive_values = {
        'x-oss-server-side-encryption',
        'x-oss-server-side-data-encryption',
    }
    for key, expected in expected_headers.items():
        normalized_key = str(key).lower()
        found = actual.get(normalized_key)
        if found is None:
            return False
        if normalized_key in case_insensitive_values:
            if str(found).upper() != str(expected).upper():
                return False
        elif found != expected:
            return False
    return True


def _validate_range(descriptor, source_length):
    if (descriptor.offset < 0
            or descriptor.length < 0
            or descriptor.offset > source_length
            or descriptor.length > source_length - descriptor.offset):
        raise ValueError("Blob descriptor range is outside the source object.")


def _materialize(bucket, source_key, target_key, byte_range, headers, *,
                 prefix=b"", source_bucket=None, source_etag=None, forbid_overwrite=False,
                 on_complete_error=None):
    """Copy a byte range on OSS, optionally prepending one locally built part."""
    import oss2

    offset, length = byte_range.offset, byte_range.length
    if length == 0:
        return bucket.put_object(target_key, prefix, headers=headers)

    copy_options = {}
    if source_etag is not None:
        copy_options["headers"] = {"x-oss-copy-source-if-match": source_etag}
    complete_options = {}
    if forbid_overwrite:
        complete_options["headers"] = {"x-oss-forbid-overwrite": "true"}
    upload_id = bucket.init_multipart_upload(target_key, headers=headers).upload_id
    completing = False
    try:
        parts = []
        if prefix:
            result = bucket.upload_part(target_key, upload_id, 1, prefix)
            parts.append(oss2.models.PartInfo(1, result.etag))
        available = _MAX_MULTIPART_UPLOAD_PARTS - len(parts)
        part_size = max(_BLOB_COPY_MIN_PART_SIZE, (length + available - 1) // available)
        end = offset + length
        for start in range(offset, end, part_size):
            part_number = len(parts) + 1
            result = bucket.upload_part_copy(
                source_bucket or bucket.bucket_name,
                source_key,
                (start, min(start + part_size, end) - 1),
                target_key, upload_id, part_number, **copy_options)
            parts.append(oss2.models.PartInfo(part_number, result.etag))
        completing = True
        return bucket.complete_multipart_upload(target_key, upload_id, parts, **complete_options)
    except BaseException:
        try:
            bucket.abort_multipart_upload(target_key, upload_id)
        except Exception:
            _LOGGER.warning(
                "Failed to abort OSS BLOB multipart upload %s for %s",
                upload_id, target_key, exc_info=True)
        if completing and on_complete_error is not None:
            on_complete_error()
        raise


def _signing_bucket(bucket, endpoint):
    """Use the requested host only for signing, keeping all I/O on the table endpoint."""
    if endpoint is None:
        return bucket

    import oss2

    match = re.fullmatch(r"(?:https://)?([a-zA-Z0-9.-]+)/*", endpoint)
    if not match:
        raise ValueError("OSS presigning requires an HTTPS endpoint.")
    return oss2.Bucket(bucket.auth, "https://" + match.group(1), bucket.bucket_name,
                       session=bucket.session, region=bucket.region)


def _signed_get(bucket, key, seconds):
    url = bucket.sign_url("GET", key, seconds, slash_safe=True)
    _validate_presigned_url(bucket, url, key)
    return url


def _validate_presigned_url(bucket, url, target_key):
    endpoint = urlsplit(bucket.endpoint)
    actual = urlsplit(url)
    expected_host = bucket.bucket_name + '.' + (endpoint.hostname or '')
    if (endpoint.scheme.lower() != 'https'
            or actual.scheme.lower() != 'https'
            or (actual.hostname or '').lower() != expected_host.lower()
            or unquote(actual.path) != '/' + target_key):
        raise OSError(
            "OSS client generated a presigned URL for an invalid target.")


def _temporary_destination(prefix, source_bucket, source_key):
    if prefix is None:
        return source_bucket, source_key[:source_key.rfind('/') + 1]
    dest = urlsplit(prefix)
    if (dest.scheme != "oss" or not re.fullmatch("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", dest.netloc)
            or not dest.path.strip("/") or dest.query or dest.fragment
            or ".." in dest.path.split("/")):
        raise ValueError("Expected a private oss://bucket/staging-prefix directory.")
    return dest.netloc, dest.path.strip("/") + "/"


def _delete_temporary_copy(get_file_io, bucket_name, key, *, version_id=None, upload_marker=None):
    import oss2

    try:
        session = oss2.Session()
        with closing(session.session):
            bucket = get_file_io()._create_oss_bucket(session, bucket_name)
            if upload_marker is not None:
                # Completion may have published the object before the client timed out.
                # A key conflict alone does not establish ownership.
                target = _head_object_if_exists(bucket, key)
                if target is None or target.headers.get(_UPLOAD_HEADER) != upload_marker:
                    return
                version_id = target.versionid
            if version_id is None:
                bucket.delete_object(key)
            else:
                bucket.delete_object(key, params={"versionId": version_id})
    except Exception:
        _LOGGER.warning("Temporary blob cleanup failed. Check deletion permissions and the staging prefix lifecycle.")


class PresignedBlob:
    def __init__(self, url, cleanup):
        self.url = url
        self._cleanup = cleanup

    def close(self):
        if self._cleanup is not None:
            self._cleanup()
            self._cleanup = None


def create_temporary_presigned_blob(file_io, table_root, descriptor, validity, *, has_security_token,
                                    header=b"", content_type=_BLOB_CONTENT_TYPE, staging_prefix=None,
                                    endpoint=None, cleanup_file_io=None):
    """Give each reader its own temporary object so cleanup cannot invalidate other URLs."""
    import oss2

    seconds = _validity_seconds(validity, has_security_token)
    source_key = _source_key(table_root, descriptor)
    source_bucket = file_io._extract_oss_bucket(descriptor.uri)
    bucket_name, prefix = _temporary_destination(staging_prefix, source_bucket, source_key)
    key = prefix + "_tmp_bloburl_" + uuid.uuid4().hex
    marker = uuid.uuid4().hex
    delete = partial(_delete_temporary_copy, cleanup_file_io or (lambda: file_io), bucket_name, key)

    session = oss2.Session()
    try:
        src = file_io._create_oss_bucket(session, source_bucket)
        dest = src if bucket_name == source_bucket else file_io._create_oss_bucket(session, bucket_name)
        signer = _signing_bucket(dest, endpoint)
        head = src.head_object(source_key)
        _validate_range(descriptor, head.content_length)
        etag = head.headers.get("ETag")
        if not etag:
            raise OSError("Missing source ETag for blob range copy.")
        headers = dict(file_io._sse_headers())
        headers.update({"Content-Type": content_type, "x-oss-object-acl": "private", _UPLOAD_HEADER: marker})
        upload = _materialize(dest, source_key, key, descriptor, headers, prefix=header,
                              source_bucket=source_bucket, source_etag=etag, forbid_overwrite=True,
                              on_complete_error=partial(delete, upload_marker=marker))
        cleanup = partial(delete, version_id=upload.versionid)
        try:
            result = dest.head_object(key)
            if result.content_length != len(header) + descriptor.length or result.content_type != content_type:
                raise OSError("Temporary blob size or type mismatch.")
            return PresignedBlob(_signed_get(signer, key, seconds), cleanup)
        except BaseException:
            cleanup()
            raise
    finally:
        session.session.close()
