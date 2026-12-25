# -*- coding: utf-8 -*-
"""workbench.storage.ltx —— LTX incremental WAL/page frame engine + Litestream + S3 sync + PITR restore."""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import struct
import subprocess
import tempfile
import threading
import time
import zlib
from pathlib import Path

from workbench.config import REPO_ROOT
from workbench.storage.s3_client import S3Client, S3Error

LTX_MAGIC = b"LTX1"
LTX_HEADER_SIZE = 100
LTX_TRAILER_SIZE = 16
LTX_FLAG_FULL_SNAPSHOT = 0x00000001
LTX_FLAG_INCREMENTAL = 0x00000002


def resolve_litestream_exe() -> str:
    env = os.environ.get("WORKBENCH_LITESTREAM_EXE", "").strip()
    if env and os.path.isfile(env):
        return env
    local_bin = REPO_ROOT / "bin" / ("litestream.exe" if os.name == "nt" else "litestream")
    if local_bin.is_file():
        return str(local_bin)
    found = shutil.which("litestream")
    return found or ""


def _page_checksum64(pgno: int, data: bytes) -> int:
    """Deterministic 64-bit page checksum (matches LTX per-page XOR accumulation semantics)."""
    h = hashlib.blake2b(struct.pack(">I", pgno) + data, digest_size=8).digest()
    return int.from_bytes(h, "big")


def _pack_ltx_header(
    *,
    flags: int,
    page_size: int,
    commit_pages: int,
    min_txid: int,
    max_txid: int,
    timestamp_ms: int,
    pre_apply_checksum: int,
) -> bytes:
    # 100-byte big-endian LTX1 header (4+4+4+4+8+8+8+8 = 48 bytes + 52 reserved)
    hdr = struct.pack(
        ">4sIIIQQQQ",
        LTX_MAGIC,
        flags & 0xFFFFFFFF,
        page_size & 0xFFFFFFFF,
        commit_pages & 0xFFFFFFFF,
        min_txid,
        max_txid,
        timestamp_ms,
        pre_apply_checksum,
    )
    return hdr + (b"\x00" * (LTX_HEADER_SIZE - len(hdr)))


def _unpack_ltx_header(buf: bytes) -> dict:
    if len(buf) < LTX_HEADER_SIZE:
        raise ValueError("LTX file too short for header")
    magic, flags, page_size, commit_pages, min_txid, max_txid, ts_ms, pre_ck = struct.unpack(
        ">4sIIIQQQQ", buf[:48]
    )
    if magic != LTX_MAGIC:
        raise ValueError(f"invalid LTX magic: {magic!r}")
    return {
        "magic": magic.decode("ascii"),
        "flags": flags,
        "page_size": page_size,
        "commit_pages": commit_pages,
        "min_txid": min_txid,
        "max_txid": max_txid,
        "timestamp_ms": ts_ms,
        "pre_apply_checksum": pre_ck,
    }


def _default_storage_config(data_dir: Path) -> dict:
    return {
        "ltx_enabled": True,
        "ltx_dir": str(data_dir / "ltx"),
        "litestream_enabled": False,
        "litestream_replica_dir": str(data_dir / "litestream-replica"),
        "parquet_dir": str(data_dir / "parquet"),
        "auto_snapshot_interval_s": 300,
        "s3": {
            "enabled": False,
            "provider": "s3",
            "endpoint_url": "",
            "bucket": "",
            "region": "auto",
            "prefix": "multi-agent-workbench",
            "access_key_id": "",
            "secret_access_key": "",
            "force_path_style": True,
        },
    }


class LtxManager:
    """Manages incremental LTX frame generation, PITR restore, Litestream daemon, and S3 replication."""

    def __init__(self, data_dir: Path, db_path: Path, now_iso_fn):
        self.data_dir = Path(data_dir)
        self.db_path = Path(db_path)
        self.now_iso = now_iso_fn
        self.config_path = self.data_dir / "storage.json"
        self.litestream_yml_path = self.data_dir / "litestream.yml"
        self._lock = threading.RLock()
        self._ls_proc: subprocess.Popen | None = None
        self._ls_last_error: str = ""
        self._config = self._load_config()
        self._ensure_dirs()
        self._write_litestream_yml()

    def _ensure_dirs(self):
        for k in ("ltx_dir", "litestream_replica_dir", "parquet_dir"):
            p = Path(self._config.get(k) or (self.data_dir / k.replace("_dir", "")))
            p.mkdir(parents=True, exist_ok=True)

    def _load_config(self) -> dict:
        base = _default_storage_config(self.data_dir)
        if self.config_path.is_file():
            try:
                raw = json.loads(self.config_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    for k, v in raw.items():
                        if k == "s3" and isinstance(v, dict):
                            base["s3"].update(v)
                        else:
                            base[k] = v
            except Exception:
                pass
        return base

    def _save_config(self):
        tmp = str(self.config_path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(self._config, ensure_ascii=False, indent=2) + "\n")
        os.replace(tmp, str(self.config_path))

    def get_config(self, mask_secrets: bool = True) -> dict:
        with self._lock:
            cfg = json.loads(json.dumps(self._config))
            if mask_secrets and isinstance(cfg.get("s3"), dict):
                sec = str(cfg["s3"].get("secret_access_key") or "")
                cfg["s3"]["has_secret"] = bool(sec)
                cfg["s3"]["secret_access_key"] = "***" if sec else ""
            return cfg

    def update_config(self, patch: dict) -> dict:
        if not isinstance(patch, dict):
            return self.get_config(mask_secrets=True)
        with self._lock:
            for k in ("ltx_enabled", "litestream_enabled"):
                if k in patch:
                    self._config[k] = bool(patch[k])
            for k in ("ltx_dir", "litestream_replica_dir", "parquet_dir"):
                if k in patch and str(patch[k] or "").strip():
                    self._config[k] = str(patch[k]).replace("\r", "").replace("\n", "").replace("\x00", "").strip()
            if "auto_snapshot_interval_s" in patch:
                try:
                    self._config["auto_snapshot_interval_s"] = max(30, min(86400, int(patch["auto_snapshot_interval_s"])))
                except Exception:
                    pass
            if isinstance(patch.get("s3"), dict):
                s3p = patch["s3"]
                s3c = self._config.setdefault("s3", _default_storage_config(self.data_dir)["s3"])
                for k in ("enabled", "force_path_style"):
                    if k in s3p:
                        s3c[k] = bool(s3p[k])
                for k in ("provider", "endpoint_url", "bucket", "region", "prefix", "access_key_id"):
                    if k in s3p:
                        s3c[k] = str(s3p[k] or "").replace("\r", "").replace("\n", "").replace("\x00", "").strip()
                if "secret_access_key" in s3p:
                    new_sec = str(s3p["secret_access_key"] or "").replace("\r", "").replace("\n", "").replace("\x00", "").strip()
                    if new_sec and new_sec != "***":
                        s3c["secret_access_key"] = new_sec
                    elif new_sec == "":
                        s3c["secret_access_key"] = ""
            self._ensure_dirs()
            self._save_config()
            self._write_litestream_yml()
            if self._config.get("litestream_enabled"):
                self.start_litestream()
            else:
                self.stop_litestream()
            return self.get_config(mask_secrets=True)

    def make_s3_client(self) -> S3Client | None:
        with self._lock:
            s3c = self._config.get("s3") or {}
            if not s3c.get("enabled"):
                return None
            cli = S3Client(
                endpoint_url=s3c.get("endpoint_url", ""),
                bucket=s3c.get("bucket", ""),
                access_key_id=s3c.get("access_key_id", ""),
                secret_access_key=s3c.get("secret_access_key", ""),
                region=s3c.get("region", "auto"),
                prefix=s3c.get("prefix", "multi-agent-workbench"),
                force_path_style=bool(s3c.get("force_path_style", True)),
            )
            return cli if cli.configured() else None

    def test_s3_connection(self, override: dict | None = None) -> dict:
        with self._lock:
            s3c = dict(self._config.get("s3") or {})
            if isinstance(override, dict):
                for k, v in override.items():
                    if k == "secret_access_key" and (v == "***" or v is None):
                        continue
                    s3c[k] = v
        cli = S3Client(
            endpoint_url=str(s3c.get("endpoint_url") or ""),
            bucket=str(s3c.get("bucket") or ""),
            access_key_id=str(s3c.get("access_key_id") or ""),
            secret_access_key=str(s3c.get("secret_access_key") or ""),
            region=str(s3c.get("region") or "auto"),
            prefix=str(s3c.get("prefix") or "multi-agent-workbench"),
            force_path_style=bool(s3c.get("force_path_style", True)),
        )
        if not cli.configured():
            return {"ok": False, "error": "请先填写完整的 S3 Endpoint、Bucket、Access Key 与 Secret Key"}
        try:
            res = cli.head_bucket()
            return {"ok": True, **res}
        except S3Error as e:
            return {"ok": False, "status": e.status, "error": str(e)}

    # ------------------------------------------------------------------ Litestream integration
    def _write_litestream_yml(self):
        def _yq(val: str) -> str:
            clean = str(val or "").replace("\r", "").replace("\n", "").replace("\x00", "")
            return json.dumps(clean, ensure_ascii=False)

        db_str = str(self.db_path).replace("\\", "/")
        rep_dir = str(Path(self._config.get("litestream_replica_dir") or (self.data_dir / "litestream-replica"))).replace("\\", "/")
        lines = [
            "# Auto-generated by Multi-Agent Workbench Storage Stack (SQLite + Litestream LTX + S3)",
            "dbs:",
            f"  - path: {_yq(db_str)}",
            "    replicas:",
            "      - type: file",
            f"        path: {_yq(rep_dir)}",
            "        sync-interval: 1s",
        ]
        s3c = self._config.get("s3") or {}
        if s3c.get("enabled") and s3c.get("bucket") and s3c.get("endpoint_url"):
            pfx = (str(s3c.get("prefix") or "multi-agent-workbench")).replace("\r", "").replace("\n", "").strip("/")
            lines.extend(
                [
                    "      - type: s3",
                    f"        bucket: {_yq(s3c.get('bucket', ''))}",
                    f"        path: {_yq(f'{pfx}/litestream')}",
                    f"        endpoint: {_yq(s3c.get('endpoint_url', ''))}",
                    f"        region: {_yq(s3c.get('region') or 'auto')}",
                    f"        force-path-style: {'true' if s3c.get('force_path_style', True) else 'false'}",
                    "        sync-interval: 2s",
                ]
            )
        self.litestream_yml_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def litestream_version(self) -> str:
        exe = resolve_litestream_exe()
        if not exe:
            return ""
        try:
            kw = {"capture_output": True, "timeout": 5, "check": False}
            if os.name == "nt":
                kw["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
            p = subprocess.run([exe, "version"], **kw)
            return (p.stdout or p.stderr or b"").decode("utf-8", errors="replace").strip()
        except Exception:
            return ""

    def start_litestream(self) -> dict:
        with self._lock:
            exe = resolve_litestream_exe()
            if not exe:
                self._ls_last_error = "litestream binary not found"
                return {"ok": False, "running": False, "error": self._ls_last_error}
            if self._ls_proc and self._ls_proc.poll() is None:
                return {"ok": True, "running": True, "pid": self._ls_proc.pid}
            self._write_litestream_yml()
            env = os.environ.copy()
            s3c = self._config.get("s3") or {}
            if s3c.get("access_key_id"):
                env["LITESTREAM_ACCESS_KEY_ID"] = str(s3c["access_key_id"])
            if s3c.get("secret_access_key"):
                env["LITESTREAM_SECRET_ACCESS_KEY"] = str(s3c["secret_access_key"])
            log_path = self.data_dir / "litestream.log"
            kw = {
                "stderr": subprocess.STDOUT,
                "env": env,
            }
            if os.name == "nt":
                kw["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
            try:
                with open(log_path, "ab") as log_fh:
                    kw["stdout"] = log_fh
                    self._ls_proc = subprocess.Popen(
                        [exe, "replicate", "-config", str(self.litestream_yml_path)],
                        **kw,
                    )
                self._ls_last_error = ""
                return {"ok": True, "running": True, "pid": self._ls_proc.pid, "config": str(self.litestream_yml_path)}
            except Exception as e:
                self._ls_last_error = str(e)
                return {"ok": False, "running": False, "error": str(e)}

    def stop_litestream(self) -> dict:
        with self._lock:
            proc = self._ls_proc
            self._ls_proc = None
            if proc and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=5)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass
            return {"ok": True, "running": False}

    # ------------------------------------------------------------------ Built-in LTX incremental frame engine
    def _ltx_dir(self) -> Path:
        p = Path(self._config.get("ltx_dir") or (self.data_dir / "ltx"))
        p.mkdir(parents=True, exist_ok=True)
        return p

    def _manifest_path(self) -> Path:
        return self._ltx_dir() / "manifest.json"

    def _load_manifest(self) -> dict:
        mp = self._manifest_path()
        if mp.is_file():
            try:
                data = json.loads(mp.read_text(encoding="utf-8"))
                if isinstance(data, dict) and isinstance(data.get("frames"), list):
                    return data
            except Exception:
                pass
        return {
            "version": 1,
            "last_txid": 0,
            "last_checksum": 0,
            "page_size": 4096,
            "page_hashes": {},
            "frames": [],
        }

    def _save_manifest(self, m: dict):
        mp = self._manifest_path()
        tmp = str(mp) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(m, ensure_ascii=False, indent=2) + "\n")
        os.replace(tmp, str(mp))

    def capture_frame(self, force_full: bool = False, sync_s3: bool = True) -> dict:
        """Take a consistent online SQLite backup and emit an LTX1 page-level frame (incremental or full)."""
        with self._lock:
            ltx_dir = self._ltx_dir()
            m = self._load_manifest()
            fd, tmp_db = tempfile.mkstemp(prefix="wb_ltx_snap_", suffix=".db")
            os.close(fd)
            try:
                src = sqlite3.connect(str(self.db_path), timeout=15)
                dst = sqlite3.connect(tmp_db)
                try:
                    src.backup(dst)
                finally:
                    dst.close()
                    src.close()
                raw_db = Path(tmp_db).read_bytes()
            finally:
                try:
                    os.unlink(tmp_db)
                except OSError:
                    pass

            if len(raw_db) < 100:
                raise RuntimeError("SQLite snapshot too small")
            page_size = struct.unpack(">H", raw_db[16:18])[0]
            if page_size == 1:
                page_size = 65536
            if page_size <= 0 or (len(raw_db) % page_size) != 0:
                page_size = 4096
            commit_pages = len(raw_db) // page_size

            prev_hashes: dict[str, str] = m.get("page_hashes") or {}
            prev_txid = int(m.get("last_txid") or 0)
            pre_ck = int(m.get("last_checksum") or 0)
            is_full = force_full or prev_txid == 0 or not prev_hashes

            new_hashes: dict[str, str] = {}
            changed_pages: list[tuple[int, bytes]] = []
            post_ck = 0
            for idx in range(commit_pages):
                pgno = idx + 1
                pg_bytes = raw_db[idx * page_size : (idx + 1) * page_size]
                ph = hashlib.sha256(pg_bytes).hexdigest()[:16]
                new_hashes[str(pgno)] = ph
                post_ck ^= _page_checksum64(pgno, pg_bytes)
                if is_full or prev_hashes.get(str(pgno)) != ph:
                    changed_pages.append((pgno, pg_bytes))

            if not is_full and not changed_pages and len(prev_hashes) == commit_pages:
                return {
                    "ok": True,
                    "skipped": True,
                    "reason": "no_page_changes",
                    "txid": prev_txid,
                    "commit_pages": commit_pages,
                    "frames_total": len(m.get("frames") or []),
                }

            txid = prev_txid + 1
            ts_ms = int(time.time() * 1000)
            flags = LTX_FLAG_FULL_SNAPSHOT if is_full else LTX_FLAG_INCREMENTAL
            header = _pack_ltx_header(
                flags=flags,
                page_size=page_size,
                commit_pages=commit_pages,
                min_txid=txid,
                max_txid=txid,
                timestamp_ms=ts_ms,
                pre_apply_checksum=pre_ck,
            )

            # Frame body: [uint32 pgno + page_size bytes]... followed by 16-byte trailer (post_ck + body_crc64)
            chunks = [header]
            for pgno, pg_bytes in changed_pages:
                chunks.append(struct.pack(">I", pgno))
                chunks.append(pg_bytes)
            body_bytes = b"".join(chunks)
            file_crc = zlib.crc32(body_bytes) & 0xFFFFFFFF
            trailer = struct.pack(">QQ", post_ck, file_crc)
            ltx_bytes = body_bytes + trailer

            fname = f"{txid:016x}-{txid:016x}.ltx"
            fpath = ltx_dir / fname
            fpath.write_bytes(ltx_bytes)
            sha256 = hashlib.sha256(ltx_bytes).hexdigest()

            entry = {
                "txid": txid,
                "filename": fname,
                "kind": "full" if is_full else "incremental",
                "page_size": page_size,
                "commit_pages": commit_pages,
                "changed_pages": len(changed_pages),
                "size_bytes": len(ltx_bytes),
                "db_size_bytes": len(raw_db),
                "pre_checksum": f"{pre_ck:016x}",
                "post_checksum": f"{post_ck:016x}",
                "sha256": sha256,
                "created_at": self.now_iso(),
                "s3_synced": False,
                "s3_key": "",
            }

            if sync_s3:
                cli = self.make_s3_client()
                if cli:
                    try:
                        up = cli.put_object(f"ltx/{fname}", ltx_bytes, content_type="application/octet-stream")
                        entry["s3_synced"] = bool(up.get("ok"))
                        entry["s3_key"] = up.get("key", "")
                    except S3Error as e:
                        entry["s3_error"] = str(e)

            m["last_txid"] = txid
            m["last_checksum"] = post_ck
            m["page_size"] = page_size
            m["page_hashes"] = new_hashes
            m["frames"].append(entry)
            self._save_manifest(m)

            if sync_s3 and entry.get("s3_synced"):
                cli = self.make_s3_client()
                if cli:
                    try:
                        cli.put_object(
                            "ltx/manifest.json",
                            self._manifest_path().read_bytes(),
                            content_type="application/json; charset=utf-8",
                        )
                    except S3Error:
                        pass

            return {"ok": True, "skipped": False, "frame": entry, "frames_total": len(m["frames"])}

    def sync_pending_to_s3(self) -> dict:
        with self._lock:
            cli = self.make_s3_client()
            if not cli:
                return {"ok": False, "synced": 0, "error": "S3 未启用或配置不完整"}
            m = self._load_manifest()
            ltx_dir = self._ltx_dir()
            synced = 0
            errors = []
            for entry in m.get("frames") or []:
                if entry.get("s3_synced"):
                    continue
                fp = ltx_dir / entry["filename"]
                if not fp.is_file():
                    continue
                try:
                    up = cli.put_object(f"ltx/{entry['filename']}", fp.read_bytes(), content_type="application/octet-stream")
                    entry["s3_synced"] = bool(up.get("ok"))
                    entry["s3_key"] = up.get("key", "")
                    entry.pop("s3_error", None)
                    synced += 1
                except S3Error as e:
                    entry["s3_error"] = str(e)
                    errors.append(f"{entry['filename']}: {e}")
            self._save_manifest(m)
            try:
                cli.put_object(
                    "ltx/manifest.json",
                    self._manifest_path().read_bytes(),
                    content_type="application/json; charset=utf-8",
                )
            except S3Error as e:
                errors.append(f"manifest.json: {e}")
            return {"ok": not errors, "synced": synced, "errors": errors}

    def restore_pitr(self, target_db_path: str, max_txid: int | None = None) -> dict:
        """Replay LTX1 frames up to max_txid, verify checksums, and validate SQLite integrity_check."""
        with self._lock:
            m = self._load_manifest()
            frames = list(m.get("frames") or [])
            if not frames:
                raise RuntimeError("no LTX frames available to restore")
            target_tx = int(max_txid) if max_txid is not None else int(frames[-1]["txid"])
            selected = [f for f in frames if int(f["txid"]) <= target_tx]
            if not selected:
                raise RuntimeError(f"no LTX frames found <= txid {target_tx}")

            # Find latest full snapshot <= target_tx to start replay
            start_idx = 0
            for i, f in enumerate(selected):
                if f.get("kind") == "full":
                    start_idx = i
            chain = selected[start_idx:]

            ltx_dir = self._ltx_dir()
            pages: dict[int, bytes] = {}
            page_size = 4096
            commit_pages = 0
            last_post_ck = 0

            for entry in chain:
                fp = ltx_dir / entry["filename"]
                raw = fp.read_bytes()
                hdr = _unpack_ltx_header(raw)
                page_size = hdr["page_size"]
                commit_pages = hdr["commit_pages"]
                body = raw[:-LTX_TRAILER_SIZE]
                post_ck, file_crc = struct.unpack(">QQ", raw[-LTX_TRAILER_SIZE:])
                if (zlib.crc32(body) & 0xFFFFFFFF) != file_crc:
                    raise RuntimeError(f"LTX CRC mismatch in {entry['filename']}")
                pos = LTX_HEADER_SIZE
                end = len(body)
                if hdr["flags"] & LTX_FLAG_FULL_SNAPSHOT:
                    pages.clear()
                while pos < end:
                    pgno = struct.unpack(">I", body[pos : pos + 4])[0]
                    pos += 4
                    pg_data = body[pos : pos + page_size]
                    pos += page_size
                    if len(pg_data) != page_size:
                        raise RuntimeError(f"truncated page {pgno} in {entry['filename']}")
                    pages[pgno] = pg_data
                # Trim pages beyond commit_pages
                for k in list(pages.keys()):
                    if k > commit_pages:
                        del pages[k]
                # Verify reconstructed DB checksum matches trailer post_ck
                calc_ck = 0
                for pgno in range(1, commit_pages + 1):
                    calc_ck ^= _page_checksum64(pgno, pages[pgno])
                if calc_ck != post_ck:
                    raise RuntimeError(f"LTX post-apply checksum mismatch at txid {entry['txid']}")
                last_post_ck = post_ck

            out = Path(target_db_path)
            out.parent.mkdir(parents=True, exist_ok=True)
            with open(out, "wb") as f:
                for pgno in range(1, commit_pages + 1):
                    f.write(pages[pgno])

            # Verify SQLite PRAGMA integrity_check on restored DB
            c = sqlite3.connect(str(out))
            try:
                res = c.execute("PRAGMA integrity_check").fetchone()
                integrity = res[0] if res else "unknown"
                task_count = int(c.execute("SELECT COUNT(*) FROM tasks").fetchone()[0])
            finally:
                c.close()
            if integrity != "ok":
                raise RuntimeError(f"restored SQLite integrity_check failed: {integrity}")
            return {
                "ok": True,
                "restored_path": str(out),
                "replayed_frames": len(chain),
                "target_txid": int(chain[-1]["txid"]),
                "commit_pages": commit_pages,
                "post_checksum": f"{last_post_ck:016x}",
                "integrity": integrity,
                "tasks_count": task_count,
            }

    def status(self) -> dict:
        with self._lock:
            m = self._load_manifest()
            frames = list(m.get("frames") or [])
            exe = resolve_litestream_exe()
            ls_running = bool(self._ls_proc and self._ls_proc.poll() is None)
            ls_rep_dir = Path(self._config.get("litestream_replica_dir") or (self.data_dir / "litestream-replica"))
            ls_files = sum(1 for _ in ls_rep_dir.rglob("*") if _.is_file()) if ls_rep_dir.is_dir() else 0
            s3c = self._config.get("s3") or {}
            return {
                "ltx_enabled": bool(self._config.get("ltx_enabled", True)),
                "ltx_dir": str(self._ltx_dir()),
                "last_txid": int(m.get("last_txid") or 0),
                "frames_count": len(frames),
                "total_ltx_bytes": sum(int(f.get("size_bytes") or 0) for f in frames),
                "s3_synced_frames": sum(1 for f in frames if f.get("s3_synced")),
                "recent_frames": frames[-10:][::-1],
                "litestream": {
                    "installed": bool(exe),
                    "exe": exe,
                    "version": self.litestream_version() if exe else "",
                    "enabled": bool(self._config.get("litestream_enabled")),
                    "running": ls_running,
                    "pid": self._ls_proc.pid if ls_running and self._ls_proc else None,
                    "config_path": str(self.litestream_yml_path),
                    "replica_dir": str(ls_rep_dir),
                    "replica_files": ls_files,
                    "last_error": self._ls_last_error,
                },
                "s3": {
                    "enabled": bool(s3c.get("enabled")),
                    "configured": bool(s3c.get("endpoint_url") and s3c.get("bucket") and s3c.get("access_key_id") and s3c.get("secret_access_key")),
                    "provider": s3c.get("provider") or "s3",
                    "endpoint_url": s3c.get("endpoint_url") or "",
                    "bucket": s3c.get("bucket") or "",
                    "region": s3c.get("region") or "auto",
                    "prefix": s3c.get("prefix") or "multi-agent-workbench",
                },
            }
