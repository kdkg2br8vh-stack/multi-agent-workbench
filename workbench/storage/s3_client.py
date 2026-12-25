# -*- coding: utf-8 -*-
"""workbench.storage.s3_client —— Zero-dependency pure-stdlib AWS SigV4 S3-compatible client.

Supports AWS S3, Cloudflare R2, Aliyun OSS (S3 endpoint), Tencent COS, and MinIO.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import hmac
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _signing_key(secret: str, date_stamp: str, region: str, service: str = "s3") -> bytes:
    k_date = _hmac_sha256(("AWS4" + secret).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    return _hmac_sha256(k_service, "aws4_request")


class S3Error(RuntimeError):
    def __init__(self, message: str, status: int = 500):
        super().__init__(message)
        self.status = status


class S3Client:
    """Minimal SigV4 S3 client (path-style by default for universal R2/MinIO/OSS/AWS compatibility)."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        bucket: str,
        access_key_id: str,
        secret_access_key: str,
        region: str = "auto",
        prefix: str = "multi-agent-workbench",
        force_path_style: bool = True,
        timeout_s: float = 30.0,
    ):
        self.endpoint_url = str(endpoint_url or "").strip().rstrip("/")
        self.bucket = str(bucket or "").strip()
        self.access_key_id = str(access_key_id or "").strip()
        self.secret_access_key = str(secret_access_key or "").strip()
        self.region = str(region or "auto").strip() or "auto"
        self.prefix = str(prefix or "").strip().strip("/")
        self.force_path_style = bool(force_path_style)
        self.timeout_s = float(timeout_s or 30.0)

    def configured(self) -> bool:
        return bool(self.endpoint_url and self.bucket and self.access_key_id and self.secret_access_key)

    def full_key(self, rel_key: str) -> str:
        clean = str(rel_key or "").lstrip("/")
        if self.prefix:
            return f"{self.prefix}/{clean}" if clean else self.prefix
        return clean

    def _build_url_and_canonical_uri(self, key: str = "") -> tuple[str, str, str]:
        if any(c in self.endpoint_url for c in ("\r", "\n", "\x00")) or any(c in self.bucket for c in ("\r", "\n", "\x00")):
            raise S3Error("invalid control character in S3 endpoint or bucket", 400)
        parsed = urllib.parse.urlparse(self.endpoint_url)
        if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
            raise S3Error(f"invalid S3 endpoint_url (only http/https allowed): {self.endpoint_url}", 400)
        quoted_key = urllib.parse.quote(key.lstrip("/"), safe="/-_.~")
        if self.force_path_style:
            host = parsed.netloc
            base_path = parsed.path.rstrip("/")
            path = f"{base_path}/{urllib.parse.quote(self.bucket, safe='')}"
            if quoted_key:
                path = f"{path}/{quoted_key}"
            url = f"{parsed.scheme}://{host}{path}"
            return url, host, path
        host = f"{self.bucket}.{parsed.netloc}"
        path = f"/{quoted_key}" if quoted_key else "/"
        url = f"{parsed.scheme}://{host}{path}"
        return url, host, path

    def _request(
        self,
        method: str,
        key: str = "",
        *,
        query: dict[str, str] | None = None,
        body: bytes = b"",
        content_type: str = "",
    ) -> tuple[int, dict[str, str], bytes]:
        if not self.configured():
            raise S3Error("S3 client not configured (endpoint_url/bucket/access_key_id/secret_access_key required)", 400)
        url, host, canonical_uri = self._build_url_and_canonical_uri(key)
        q_items = sorted((str(k), str(v)) for k, v in (query or {}).items())
        canonical_qs = "&".join(
            f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}"
            for k, v in q_items
        )
        if canonical_qs:
            url = f"{url}?{canonical_qs}"

        now = _dt.datetime.now(_dt.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")
        payload_hash = hashlib.sha256(body).hexdigest()

        headers_to_sign = {
            "host": host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
        }
        if content_type:
            headers_to_sign["content-type"] = content_type

        sorted_h = sorted(headers_to_sign.items())
        canonical_headers = "".join(f"{k}:{v}\n" for k, v in sorted_h)
        signed_headers = ";".join(k for k, _ in sorted_h)
        canonical_request = "\n".join(
            [method.upper(), canonical_uri, canonical_qs, canonical_headers, signed_headers, payload_hash]
        )
        credential_scope = f"{date_stamp}/{self.region}/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        sig = hmac.new(
            _signing_key(self.secret_access_key, date_stamp, self.region, "s3"),
            string_to_sign.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        auth_header = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key_id}/{credential_scope}, "
            f"SignedHeaders={signed_headers}, Signature={sig}"
        )

        req_headers = {
            "x-amz-date": amz_date,
            "x-amz-content-sha256": payload_hash,
            "Authorization": auth_header,
        }
        if content_type:
            req_headers["Content-Type"] = content_type
        if body:
            req_headers["Content-Length"] = str(len(body))

        req = urllib.request.Request(url, data=body if method.upper() in ("PUT", "POST") else None, headers=req_headers, method=method.upper())
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
        except urllib.error.HTTPError as e:
            err_body = ""
            try:
                err_body = e.read().decode("utf-8", errors="replace")[:400]
            except Exception:
                pass
            raise S3Error(f"S3 {method} {key or '/'} HTTP {e.code}: {err_body or e.reason}", int(e.code))
        except Exception as e:
            raise S3Error(f"S3 {method} {key or '/'} network error: {e}", 502)

    def head_bucket(self) -> dict:
        status, _, _ = self._request("HEAD", "")
        return {"ok": 200 <= status < 300, "status": status, "bucket": self.bucket, "endpoint_url": self.endpoint_url}

    def put_object(self, rel_key: str, data: bytes, content_type: str = "application/octet-stream") -> dict:
        key = self.full_key(rel_key)
        status, hdrs, _ = self._request("PUT", key, body=data, content_type=content_type)
        return {
            "ok": 200 <= status < 300,
            "status": status,
            "key": key,
            "size": len(data),
            "etag": hdrs.get("etag", "").strip('"'),
        }

    def get_object(self, rel_key: str) -> bytes:
        key = self.full_key(rel_key)
        _, _, raw = self._request("GET", key)
        return raw

    def list_objects(self, rel_prefix: str = "", max_keys: int = 200) -> list[dict]:
        pfx = self.full_key(rel_prefix)
        _, _, raw = self._request(
            "GET",
            "",
            query={"list-type": "2", "prefix": pfx, "max-keys": str(max(1, min(int(max_keys), 1000)))},
        )
        items: list[dict] = []
        root = ET.fromstring(raw.decode("utf-8", errors="replace"))
        for elem in root.iter():
            if elem.tag.endswith("Contents"):
                rec = {}
                for child in elem:
                    tag = child.tag.split("}")[-1]
                    rec[tag] = child.text or ""
                if rec.get("Key"):
                    items.append(
                        {
                            "key": rec["Key"],
                            "size": int(rec.get("Size") or 0),
                            "last_modified": rec.get("LastModified") or "",
                            "etag": (rec.get("ETag") or "").strip('"'),
                        }
                    )
        return items
