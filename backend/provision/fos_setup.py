"""Fastly Object Storage (FOS) bucket and access-key provisioning helpers."""

from __future__ import annotations

import concurrent.futures
import threading
import time
from typing import Any

from botocore.exceptions import ClientError

from backend.core.fastly.client import fastly, is_fastly_auth_error, is_mock_mode  # noqa: E402
from backend.core.fos_client import build_direct_fos_s3_client
from backend.provision.cli import BOLD, _c, info, ok, warn  # noqa: E402

_PROVISION_CLASS_A: set[str] = {
    "CREATE_BUCKET",
    "DELETE_BUCKET",
    "DELETE_OBJECT",
    "DELETE_OBJECTS",
    "LIST_MULTIPART_UPLOADS",
    "ABORT_MULTIPART_UPLOAD",
}


class _ProvisioningTracker:
    """Wraps a boto3 S3 client so every call lands in usage_log."""

    def __init__(self, client, service_id: str, bucket_name: str, context: str):
        self._client = client
        self._service_id = service_id
        self._bucket_name = bucket_name
        self._context = context  # e.g. "provision:bucket-name" or "teardown:bucket-name"
        self._calls: list[dict] = []
        self._lock = threading.Lock()

    def get_paginator(self, operation_name):
        return _ProvisioningPaginator(self._client.get_paginator(operation_name), operation_name, self)

    def __getattr__(self, name):
        attr = getattr(self._client, name)
        if not callable(attr) or name.startswith("_"):
            return attr
        op = name.upper()

        def tracked(*args: Any, **kwargs: Any) -> Any:
            t0 = time.time()
            status: str | int = "OK"
            exc_raised = None
            try:
                response = attr(*args, **kwargs)
                if isinstance(response, dict):
                    meta = response.get("ResponseMetadata") or {}
                    code = meta.get("HTTPStatusCode")
                    if isinstance(code, int):
                        status = code
                return response
            except ClientError as exc:
                err_code = exc.response.get("Error", {}).get("Code", "Error")
                status = f"Error:{err_code}"
                exc_raised = exc
                raise
            except Exception as exc:
                status = f"Error:{type(exc).__name__}"
                exc_raised = exc
                raise
            finally:
                elapsed_ms = round((time.time() - t0) * 1000, 2)
                self._record(op, args, kwargs, elapsed_ms, status, exception=exc_raised)

        return tracked

    def _record(self, op: str, args, kwargs, elapsed_ms: float, status, exception=None):
        bucket = kwargs.get("Bucket") or (args[0] if args else "") or self._bucket_name
        key = kwargs.get("Key", "")
        path = f"{bucket}/{key}" if key else bucket
        details = "Class A · provisioning" if op in _PROVISION_CLASS_A else "Class B · provisioning"
        with self._lock:
            self._calls.append(
                {
                    "service": "FOS",
                    "method": op,
                    "path": path or "FOS Operation",
                    "time_ms": elapsed_ms,
                    "status": status,
                    "details": details,
                    "caller": f"provision.{op.lower()}",
                }
            )

    def flush(self) -> int:
        with self._lock:
            if not self._calls:
                return 0
            batch = self._calls[:]
            self._calls.clear()
        try:
            from backend.core import metadata as metadata_db

            metadata_db.log_usage_calls(self._service_id, batch, process_context=self._context)
            return len(batch)
        except Exception:
            return 0

    def close(self) -> None:
        close_fn = getattr(self._client, "close", None)
        if callable(close_fn):
            close_fn()


class _ProvisioningPaginator:
    def __init__(self, paginator, operation_name: str, tracker: _ProvisioningTracker):
        self._paginator = paginator
        self._operation_name = operation_name
        self._tracker = tracker

    def paginate(self, **kwargs):
        op = self._operation_name.upper()
        underlying = self._paginator.paginate(**kwargs)
        bucket = kwargs.get("Bucket") or self._tracker._bucket_name
        prefix = kwargs.get("Prefix", "")
        path = f"{bucket}/{prefix}" if prefix else bucket
        for page in underlying:
            t0 = time.time()
            self._tracker._record(op, (), {"Bucket": bucket}, round((time.time() - t0) * 1000, 2), "OK")
            if self._tracker._calls and self._tracker._calls[-1]["method"] == op:
                self._tracker._calls[-1]["time_ms"] = 0.0
                self._tracker._calls[-1]["path"] = path
            yield page


class _MockS3ClientForProvisioning:
    """Mock S3 client used during FASTLY_MOCK_MODE=1 to bypass real FOS network calls."""

    def __init__(self):
        self.meta = type("Meta", (), {"events": type("Events", (), {"register": lambda *a, **kw: None})()})()

    def head_bucket(self, Bucket):
        raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket")

    def create_bucket(self, Bucket, CreateBucketConfiguration=None):
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def delete_bucket(self, Bucket):
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def list_multipart_uploads(self, Bucket):
        return {"Uploads": []}

    def get_paginator(self, operation_name):
        class _MockPaginator:
            def paginate(self, **kwargs):
                return []

        return _MockPaginator()

    def delete_objects(self, Bucket, Delete):
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}


def _get_fos_s3_client(
    access_key: Any,
    secret_key: Any,
    region: Any,
    *,
    service_id: str | None = None,
    bucket_name: str = "",
    context: str = "",
) -> Any:
    if is_mock_mode():
        client: Any = _MockS3ClientForProvisioning()
    else:
        client = build_direct_fos_s3_client(access_key=access_key, secret_key=secret_key, region=region)
    if service_id:
        return _ProvisioningTracker(client, service_id, bucket_name, context or f"provision:{bucket_name}")
    return client


def ensure_fos_bucket(
    name: str,
    region: str,
    access_key: str,
    secret_key: str,
    status_cb=None,
    *,
    service_id: str | None = None,
    on_created=None,
    system_generated: bool = True,
    on_name_selected=None,
    max_attempts: int | None = None,
) -> bool:
    """Create the bucket via Boto3 (S3 API). Returns True on success."""
    from backend.provision.opaque_names import (
        MAX_COLLISION_ATTEMPTS,
        generate_opaque_bucket_name,
        is_bucket_collision_error,
    )

    attempts = (max_attempts or MAX_COLLISION_ATTEMPTS) if system_generated else 1
    candidate = name
    for attempt in range(1, attempts + 1):
        if on_name_selected:
            on_name_selected(candidate)
        s3 = _get_fos_s3_client(
            access_key,
            secret_key,
            region,
            service_id=service_id,
            bucket_name=candidate,
            context=f"provision:{candidate}",
        )
        try:
            try:
                s3.head_bucket(Bucket=candidate)
                if system_generated and attempt < attempts:
                    warn(f"FOS bucket '{candidate}' already exists (attempt {attempt}/{attempts}); retrying…")
                    candidate = generate_opaque_bucket_name()
                    continue
                raise RuntimeError(f"Bucket {_c(BOLD, candidate)} already exists and cannot be adopted")
            except ClientError as exc:
                error_code = exc.response.get("Error", {}).get("Code", "")
                if error_code == "404":
                    pass
                elif error_code in ("403", "Forbidden", "AccessDenied"):
                    if system_generated and attempt < attempts:
                        warn(f"FOS bucket '{candidate}' is unavailable (attempt {attempt}/{attempts}); retrying…")
                        candidate = generate_opaque_bucket_name()
                        continue
                    raise RuntimeError(
                        f"Bucket {_c(BOLD, candidate)} exists but access denied. "
                        f"Verify FOS credentials have permission to HeadBucket: {exc}"
                    )
                else:
                    raise RuntimeError(f"Could not check FOS bucket status: {exc}")
            info(f"Creating FOS bucket {_c(BOLD, candidate)} in {_c(BOLD, region)}…")
            if status_cb:
                status_cb(f"⏳ Creating bucket '{candidate}' in {region}...")
            try:
                if region == "us-east-1":
                    s3.create_bucket(Bucket=candidate)
                else:
                    s3.create_bucket(Bucket=candidate, CreateBucketConfiguration={"LocationConstraint": region})
                ok("FOS bucket created")
                if on_created:
                    on_created()
                if status_cb:
                    status_cb("✅ Bucket created.")
                return True
            except ClientError as exc:
                if system_generated and attempt < attempts and is_bucket_collision_error(exc):
                    warn(f"FOS bucket '{candidate}' collision on create (attempt {attempt}/{attempts}); retrying…")
                    candidate = generate_opaque_bucket_name()
                    continue
                raise RuntimeError(f"Could not create FOS bucket via S3 API: {exc}")
        finally:
            if isinstance(s3, _ProvisioningTracker):
                s3.flush()
            close_fn = getattr(s3, "close", None)
            if callable(close_fn):
                close_fn()
    raise RuntimeError(f"Could not allocate an available FOS bucket name after {attempts} attempts.")


def delete_fos_bucket(
    name: str, region: str, access_key: str, secret_key: str, status_cb=None, *, service_id: str | None = None
):
    """Delete the bucket via Boto3, emptying it first if necessary."""
    s3 = _get_fos_s3_client(
        access_key, secret_key, region, service_id=service_id, bucket_name=name, context=f"teardown:{name}"
    )
    try:
        try:
            s3.head_bucket(Bucket=name)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "404":
                ok(f"FOS bucket {_c(BOLD, name)} already deleted")
                return
            raise RuntimeError(f"Could not check FOS bucket status: {exc}")

        def empty_bucket():
            deleted_count = 0

            def _report():
                if status_cb and deleted_count > 0:
                    status_cb(f"🧹 Emptying bucket '{name}'... (deleted {deleted_count:,} objects so far)")

            try:
                uploads = s3.list_multipart_uploads(Bucket=name).get("Uploads", [])
                for u in uploads:
                    s3.abort_multipart_upload(Bucket=name, Key=u["Key"], UploadId=u["UploadId"])
                    deleted_count += 1
            except Exception:
                pass
            found_any = False
            paginator = s3.get_paginator("list_objects_v2")

            def delete_batch(batch):
                s3.delete_objects(Bucket=name, Delete={"Objects": batch})
                return len(batch)

            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
                futures = set()
                for page in paginator.paginate(Bucket=name):
                    objects = page.get("Contents", [])
                    if objects:
                        found_any = True
                        delete_list = [{"Key": obj["Key"]} for obj in objects]
                        for j in range(0, len(delete_list), 1000):
                            batch = delete_list[j : j + 1000]
                            futures.add(executor.submit(delete_batch, batch))
                    done = {f for f in futures if f.done()}
                    for f in done:
                        try:
                            deleted_count += f.result()
                        except Exception:
                            pass
                    futures -= done
                    if done:
                        _report()
                for f in concurrent.futures.as_completed(futures):
                    try:
                        deleted_count += f.result()
                    except Exception:
                        pass
                    _report()
            return found_any

        if status_cb:
            status_cb(f"🧹 Emptying bucket '{name}'...")
        empty_bucket()
        info(f"Deleting FOS bucket {_c(BOLD, name)}…")
        if status_cb:
            status_cb(f"⏳ Deleting bucket '{name}'...")
        from tenacity import Retrying, retry_if_exception, stop_after_attempt

        max_attempts = 15

        def _is_bucket_not_empty(exc: BaseException) -> bool:
            return isinstance(exc, ClientError) and exc.response.get("Error", {}).get("Code") == "BucketNotEmpty"

        def _before_sleep(retry_state) -> None:
            attempt = retry_state.attempt_number
            wait_time = 2 if attempt <= 6 else 5
            if status_cb:
                status_cb(f"⏳ Bucket not empty (attempt {attempt}/{max_attempts}), retrying in {wait_time}s...")

        try:
            for attempt in Retrying(
                stop=stop_after_attempt(max_attempts),
                wait=lambda rs: 2 if rs.attempt_number <= 6 else 5,
                retry=retry_if_exception(_is_bucket_not_empty),
                before_sleep=_before_sleep,
                sleep=lambda s: time.sleep(s),
                reraise=True,
            ):
                with attempt:
                    if attempt.retry_state.attempt_number > 1:
                        empty_bucket()
                    s3.delete_bucket(Bucket=name)
                    ok("FOS bucket deleted")
                    if status_cb:
                        status_cb("✅ Bucket deleted.")
                    return
        except ClientError as exc:
            raise RuntimeError(f"Could not delete FOS bucket after {max_attempts} attempts: {exc}") from exc
    finally:
        if isinstance(s3, _ProvisioningTracker):
            s3.flush()
        close_fn = getattr(s3, "close", None)
        if callable(close_fn):
            close_fn()


class FastlyTokenPermissionError(RuntimeError):
    """The Fastly API refused the token (HTTP 401/403), so the answer is unknown."""

    def __init__(self, message: str, *, status: str) -> None:
        super().__init__(message)
        self.status = status


def product_enabled(token: str, product_id: str) -> bool:
    """Return True if the Fastly account behind ``token`` has ``product_id`` enabled.

    Fastly answers 404 for a product that is not enabled. A 401/403 means the token cannot
    ask, which raises ``FastlyTokenPermissionError``; any other failure is treated as enabled
    so the later product call reports the real error.
    """
    try:
        body = fastly("GET", f"/enabled-products/v1/{product_id}", token=token)
    except RuntimeError as exc:
        message = str(exc)
        if is_fastly_auth_error(exc):
            status = "401" if message.startswith("HTTP 401 ") else "403"
            raise FastlyTokenPermissionError(
                f"Fastly refused this API token (HTTP {status}) when checking whether {product_id} is enabled.",
                status=status,
            ) from exc
        return not message.startswith("HTTP 404 ")
    return not (isinstance(body, dict) and body.get("enabled") is False)


def object_storage_enabled(token: str) -> bool:
    """Return True if the account has Object Storage enabled."""
    return product_enabled(token, "object_storage")


def find_fos_key(description: str, token: str) -> dict | None:
    try:
        resp = fastly("GET", "/resources/object-storage/access-keys", token=token)
        for key in resp.get("data", []):
            if key.get("description") == description:
                return key
    except RuntimeError:
        pass
    return None


def ensure_fos_access_key(
    description: str,
    state: dict,
    token: str,
    *,
    permission: str = "read-write-objects",
    buckets: list[str] | None = None,
    status_cb=None,
) -> dict:
    """Create an FOS access key and return {id, access_key, secret_key}."""
    existing = find_fos_key(description, token)
    if existing:
        if description.startswith("fos-log-analysis-"):
            warn(f"An FOS key with description '{description}' already exists. Recreating...")
            if status_cb:
                status_cb(f"🔄 Recreating existing key '{description}'...")
            fastly(
                "DELETE",
                f"/resources/object-storage/access-keys/{existing['access_key']}",
                token=token,
                expect_empty=True,
            )
        else:
            raise RuntimeError("FOS access key exists and is not managed by this tool.")
    info(f"Creating FOS access key ({permission})…")
    if status_cb:
        status_cb(f"⏳ Creating {permission} access key...")
    payload: dict[str, Any] = {"permission": permission, "description": description}
    if buckets:
        payload["buckets"] = buckets
    key = fastly("POST", "/resources/object-storage/access-keys", payload, token=token)
    ok(f"FOS access key created  (key: {key['access_key']})")
    if status_cb:
        status_cb("✅ Access key created.")
    return {"id": key["access_key"], "access_key": key["access_key"], "secret_key": key["secret_key"]}


def delete_fos_access_key(key_id: str, token: str, status_cb=None):
    info(f"Deleting FOS access key {key_id}…")
    if status_cb:
        status_cb(f"⏳ Deleting access key {key_id}...")
    try:
        fastly("DELETE", f"/resources/object-storage/access-keys/{key_id}", token=token, expect_empty=True)
        ok("FOS access key deleted")
        if status_cb:
            status_cb("✅ Access key deleted.")
    except RuntimeError as exc:
        if "404" in str(exc):
            ok("FOS access key already deleted")
        else:
            raise exc


def delete_fos_tokens_for_service(service_id: str, token: str, status_cb=None):
    """List all FOS access keys and delete ones matching this service's patterns.

    A key that is already gone (404) counts as deleted; any other failure raises after every
    matching key has been tried.
    """
    resp = fastly("GET", "/resources/object-storage/access-keys", token=token)
    keys = resp.get("data", [])
    patterns = [
        f"fos-log-analysis-{service_id}",
        f"fos-log-analysis-temp-admin-{service_id}",
        f"temp-teardown-{service_id}",
    ]
    deleted_count = 0
    failed: list[str] = []
    for key in keys:
        desc = key.get("description", "")
        if any(desc.startswith(p) for p in patterns):
            key_id = key.get("access_key")
            try:
                fastly("DELETE", f"/resources/object-storage/access-keys/{key_id}", token=token, expect_empty=True)
                info(f"Deleted FOS key: {desc}")
                deleted_count += 1
            except RuntimeError as exc:
                if "404" not in str(exc):
                    warn(f"Failed to delete FOS key {desc}: {exc}")
                    failed.append(f"{key_id}: {exc}")
    if deleted_count > 0:
        ok(f"Deleted {deleted_count} FOS access key(s)")
    if status_cb:
        status_cb(f"✅ Deleted {deleted_count} FOS access key(s).")
    if failed:
        raise RuntimeError(f"Could not delete FOS access key(s): {'; '.join(failed)}")


def delete_fos_prefix(
    bucket_name: str,
    region: str,
    access_key: str,
    secret_key: str,
    prefix: str,
    exclude_prefix: str | None = None,
    status_cb=None,
    *,
    service_id: str | None = None,
):
    """Delete all objects with prefix, optionally excluding those starting with exclude_prefix."""
    s3 = _get_fos_s3_client(
        access_key,
        secret_key,
        region,
        service_id=service_id,
        bucket_name=bucket_name,
        context=f"delete_prefix:{prefix}",
    )
    try:
        try:
            s3.head_bucket(Bucket=bucket_name)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "404":
                return
            raise RuntimeError(f"Could not check FOS bucket status: {exc}")
        deleted_count = 0
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
            objects = page.get("Contents", [])
            if objects:
                delete_list = []
                for obj in objects:
                    key = obj["Key"]
                    if exclude_prefix and key.startswith(exclude_prefix):
                        continue
                    delete_list.append({"Key": key})
                if delete_list:
                    for j in range(0, len(delete_list), 1000):
                        batch = delete_list[j : j + 1000]
                        s3.delete_objects(Bucket=bucket_name, Delete={"Objects": batch})
                        deleted_count += len(batch)
                        if status_cb:
                            status_cb(
                                f"🧹 Deleting cloud files under '{prefix}'... (deleted {deleted_count:,} objects so far)"
                            )
        if status_cb:
            status_cb(f"✅ Deleted {deleted_count:,} cloud files.")
    except Exception as e:
        if status_cb:
            status_cb(f"⚠️ Warning: Failed to delete cloud files under prefix '{prefix}': {e}")
    finally:
        if isinstance(s3, _ProvisioningTracker):
            s3.flush()
        close_fn = getattr(s3, "close", None)
        if callable(close_fn):
            close_fn()
