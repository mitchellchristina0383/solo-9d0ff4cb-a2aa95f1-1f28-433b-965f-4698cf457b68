"""单条录音取件：现用音频卷优先，必要时回退到取件开始时的快照包。

取件规则：
  1. 从现用 index.vol 里按“索引序号”（position）选一条已完成录音；rec_id 相同的
     多条录音因序号不同可以分开选。
  2. 先读现用 audio.vol。记录越界、读不全或整段 CRC32 与索引不符时，才回退。
  3. 回退范围严格限定为“取件开始时 current 指向的那份快照包”，不搜索更早/更新
     的快照；包内必须存在**同序号且 64 字节索引记录逐字节相同**的副本。
  4. 两种来源都要在发出响应头之前，对将要交付的整段音频做 CRC32 校验。
  5. 所有读取都按固定大小分块，服务端内存不随录音长度增长；取件过程不持有
     存储写锁，也不修改任何文件，因此期间仍可写入录音、发布快照。
"""

from __future__ import annotations

import io
import json
import os
import tarfile
import threading
import time
import zlib
from dataclasses import dataclass
from typing import Iterator, Optional

from .snapshot import SnapshotManager
from .storage import INDEX_RECORD_SIZE, IndexRecord, VolumeStorage

# 取件读取块大小；测试可用环境变量调小并加延迟，放大“校验/传输中途”窗口
def _env_num(name: str, default, cast):
    try:
        value = cast(os.environ.get(name, default))
    except (TypeError, ValueError):
        return cast(default)
    return value


READ_CHUNK = max(1, _env_num("RETRIEVE_CHUNK_BYTES", 65536, int))
READ_CHUNK_DELAY = max(0.0, _env_num("RETRIEVE_CHUNK_DELAY_S", 0.0, float))
_INDEX_READ_CHUNK = 64 * 1024
_INDEX_READ_CHUNK -= _INDEX_READ_CHUNK % INDEX_RECORD_SIZE
assert _INDEX_READ_CHUNK > 0


class RetrievalError(Exception):
    """取件失败；message 是可直接展示给值班员的中文原因。"""

    def __init__(self, message: str, status: int = 503):
        super().__init__(message)
        self.message = message
        self.status = status


def _short_read(label: str, got: int, want: int) -> RetrievalError:
    return RetrievalError(f"{label}读不全：应读 {want} 字节，实际只读到 {got} 字节")


def _crc_stream(read, length: int, label: str) -> tuple[int, int]:
    """分块读满 length 字节并算 CRC32；返回 (total, crc)。"""
    crc = 0
    total = 0
    remaining = length
    while remaining > 0:
        chunk = read(min(READ_CHUNK, remaining))
        if not chunk:
            raise _short_read(label, total, length)
        crc = zlib.crc32(chunk, crc)
        total += len(chunk)
        remaining -= len(chunk)
        if READ_CHUNK_DELAY:
            time.sleep(READ_CHUNK_DELAY)
    return total, crc & 0xFFFFFFFF


class _BoundedReader:
    """把底层文件限制在 [start, start+length) 区间内顺序读取。"""

    def __init__(self, fileobj, length: int):
        self._f = fileobj
        self._left = length

    def read(self, size: int) -> bytes:
        if self._left <= 0:
            return b""
        data = self._f.read(min(size, self._left))
        self._left -= len(data)
        return data

    def close(self) -> None:
        self._f.close()


class _LiveAudio:
    """现用 audio.vol 中的一条录音。"""

    label = "现用音频卷"

    def __init__(self, storage: VolumeStorage, rec: IndexRecord):
        self.storage = storage
        self.rec = rec

    def _check_bounds(self) -> None:
        size = self.storage.audio_file_size()
        end = self.rec.offset + self.rec.length
        if end > size:
            raise RetrievalError(
                f"现用音频卷读不全：记录需要到第 {end} 字节，卷当前只有 {size} 字节"
            )

    def _open(self) -> _BoundedReader:
        self._check_bounds()
        try:
            f = open(self.storage.audio_path, "rb")
        except OSError as exc:
            raise RetrievalError(
                f"现用音频卷无法打开：{exc.strerror or exc}"
            ) from exc
        try:
            f.seek(self.rec.offset)
        except OSError as exc:
            f.close()
            raise RetrievalError(
                f"现用音频卷无法定位到偏移 {self.rec.offset}：{exc.strerror or exc}"
            ) from exc
        return _BoundedReader(f, self.rec.length)

    def verify(self) -> int:
        reader = self._open()
        try:
            total, crc = _crc_stream(reader.read, self.rec.length, self.label)
        except OSError as exc:
            raise RetrievalError(
                f"现用音频卷读取失败：{exc.strerror or exc}"
            ) from exc
        finally:
            reader.close()
        if crc != self.rec.crc32:
            raise RetrievalError(
                f"现用音频卷 CRC32 不符：索引记录 0x{self.rec.crc32:08x}，"
                f"实际 0x{crc:08x}"
            )
        return total

    def iter_bytes(self) -> Iterator[bytes]:
        reader = self._open()
        try:
            while True:
                chunk = reader.read(READ_CHUNK)
                if not chunk:
                    break
                yield chunk
                if READ_CHUNK_DELAY:
                    time.sleep(READ_CHUNK_DELAY)
        except OSError as exc:
            raise RetrievalError(
                f"现用音频卷传输中断：{exc.strerror or exc}"
            ) from exc
        finally:
            reader.close()


class _SnapshotPackage:
    """取件开始时已发布的那份快照包（snapshot.tar.gz）。"""

    def __init__(self, current: dict):
        self.job_id: str = current["job_id"]
        self.tar_path: str = current["path"]
        self.audio_size = 0
        # index.vol 原文（按 64 字节分块读取后拼成一份 bytes，不整包解压到内存）
        self.index_blob = b""
        self.manifest: Optional[dict] = None
        self._loaded = False

    @property
    def index_count(self) -> int:
        return len(self.index_blob) // INDEX_RECORD_SIZE

    def record_raw(self, position: int) -> Optional[bytes]:
        if position < 0 or position >= self.index_count:
            return None
        start = position * INDEX_RECORD_SIZE
        return self.index_blob[start : start + INDEX_RECORD_SIZE]

    # ---------- 加载与结构校验 ----------

    def load(self) -> None:
        if self._loaded:
            return
        try:
            with tarfile.open(self.tar_path, "r:gz") as tf:
                members = {m.name: m for m in tf.getmembers()}
                for name in ("audio.vol", "index.vol", "manifest.json"):
                    if name not in members or not members[name].isfile():
                        raise RetrievalError(f"快照包缺少 {name}")
                self.audio_size = members["audio.vol"].size
                index_size = members["index.vol"].size
                if index_size % INDEX_RECORD_SIZE != 0:
                    raise RetrievalError(
                        "快照包 index.vol 长度不是 64 字节的整数倍"
                    )
                mf = tf.extractfile(members["manifest.json"])
                try:
                    raw_manifest = mf.read()
                finally:
                    mf.close()
                try:
                    self.manifest = json.loads(raw_manifest)
                except (ValueError, UnicodeDecodeError) as exc:
                    raise RetrievalError(f"快照包 manifest.json 损坏：{exc}") from exc
                self._check_manifest(index_size)
                index_file = tf.extractfile(members["index.vol"])
                try:
                    self.index_blob = self._read_index(index_file, index_size)
                finally:
                    index_file.close()
        except RetrievalError:
            raise
        except (OSError, tarfile.TarError, EOFError) as exc:
            raise RetrievalError(f"快照包无法读取：{exc}") from exc
        self._loaded = True

    def _check_manifest(self, index_size: int) -> None:
        m = self.manifest or {}
        if m.get("snapshot_id") != self.job_id:
            raise RetrievalError("快照包 manifest 的 snapshot_id 与发布包不一致")
        rp = m.get("recovery_point") or {}
        if rp.get("index_records") != index_size // INDEX_RECORD_SIZE:
            raise RetrievalError("快照包 manifest 恢复点记录数与 index.vol 不符")
        volumes = m.get("volumes") or {}
        audio_meta = volumes.get("audio.vol") or {}
        index_meta = volumes.get("index.vol") or {}
        if audio_meta.get("size") != self.audio_size:
            raise RetrievalError("快照包 manifest 的 audio.vol 大小与实际不符")
        if index_meta.get("size") != index_size:
            raise RetrievalError("快照包 manifest 的 index.vol 大小与实际不符")
        records = m.get("records")
        if not isinstance(records, list) or len(records) != index_size // INDEX_RECORD_SIZE:
            raise RetrievalError("快照包 manifest 的索引条目数与 index.vol 不符")

    @staticmethod
    def _read_index(fileobj, index_size: int) -> bytes:
        buf = io.BytesIO()
        remaining = index_size
        while remaining > 0:
            chunk = fileobj.read(min(_INDEX_READ_CHUNK, remaining))
            if not chunk:
                raise RetrievalError(
                    f"快照包 index.vol 读不全：应读 {index_size} 字节，"
                    f"实际只读到 {index_size - remaining} 字节"
                )
            if len(chunk) % INDEX_RECORD_SIZE != 0:
                raise RetrievalError("快照包 index.vol 记录不完整")
            for i in range(0, len(chunk), INDEX_RECORD_SIZE):
                try:
                    IndexRecord.unpack(chunk[i : i + INDEX_RECORD_SIZE])
                except ValueError as exc:
                    raise RetrievalError(f"快照包 index.vol 记录损坏：{exc}") from exc
            buf.write(chunk)
            remaining -= len(chunk)
        return buf.getvalue()

    # ---------- 匹配与校验 ----------

    def verify_copy(self, position: int, live_raw: bytes) -> IndexRecord:
        """确认包内有同序号、逐字节相同的索引记录，且音频整段 CRC 一致。"""
        raw = self.record_raw(position)
        if raw is None:
            raise RetrievalError(
                f"快照包索引只有 {self.index_count} 条，没有第 {position} 条记录"
            )
        if raw != live_raw:
            raise RetrievalError(
                f"快照包第 {position} 条索引记录与现用索引不相同"
            )
        rec = IndexRecord.unpack(raw)
        end = rec.offset + rec.length
        if end > self.audio_size:
            raise RetrievalError(
                f"快照包音频读不全：记录需要到第 {end} 字节，"
                f"包内 audio.vol 只有 {self.audio_size} 字节"
            )
        reader = self._open_audio(rec.offset, rec.length)
        try:
            try:
                _, crc = _crc_stream(reader.read, rec.length, "快照包音频")
            except OSError as exc:
                raise RetrievalError(
                    f"快照包音频读取失败：{exc.strerror or exc}"
                ) from exc
        finally:
            reader.close()
        if crc != rec.crc32:
            raise RetrievalError(
                f"快照包音频 CRC32 不符：索引记录 0x{rec.crc32:08x}，"
                f"实际 0x{crc:08x}"
            )
        return rec

    def _open_audio(self, offset: int, length: int) -> _BoundedReader:
        try:
            tf = tarfile.open(self.tar_path, "r:gz")
        except (OSError, tarfile.TarError) as exc:
            raise RetrievalError(
                f"快照包 {self.job_id} 无法打开：{exc}"
            ) from exc
        try:
            member = tf.getmember("audio.vol")
            fileobj = tf.extractfile(member)
            if fileobj is None:
                raise RetrievalError("快照包 audio.vol 不是普通文件")
            fileobj.seek(offset)
        except RetrievalError:
            tf.close()
            raise
        except (OSError, tarfile.TarError, KeyError) as exc:
            tf.close()
            raise RetrievalError(
                f"快照包 {self.job_id} 音频无法定位：{exc}"
            ) from exc
        return _BoundedReader(_TarMemberCloser(tf, fileobj), length)

    def iter_bytes(self, offset: int, length: int) -> Iterator[bytes]:
        reader = self._open_audio(offset, length)
        try:
            remaining = length
            while remaining > 0:
                chunk = reader.read(min(READ_CHUNK, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                yield chunk
                if READ_CHUNK_DELAY:
                    time.sleep(READ_CHUNK_DELAY)
        except OSError as exc:
            raise RetrievalError(f"快照包音频传输中断：{exc}") from exc
        finally:
            reader.close()


class _TarMemberCloser:
    """关闭成员文件时一并关闭 tarfile（含 gzip 句柄）。"""

    def __init__(self, tf: tarfile.TarFile, fileobj):
        self._tf = tf
        self._f = fileobj

    def read(self, size: int) -> bytes:
        return self._f.read(size)

    def close(self) -> None:
        try:
            self._f.close()
        finally:
            self._tf.close()


@dataclass
class PreparedDownload:
    source: str  # live | snapshot
    snapshot_id: Optional[str]
    rec: IndexRecord
    length: int
    crc32: int
    _live: Optional[_LiveAudio] = None
    _package: Optional[_SnapshotPackage] = None

    def iter_bytes(self) -> Iterator[bytes]:
        if self.source == "live":
            assert self._live is not None
            source = self._live.iter_bytes()
        else:
            assert self._package is not None
            source = self._package.iter_bytes(self.rec.offset, self.rec.length)
        # 传输时再算一遍 CRC：校验与传输之间若被并发改坏，宁可中断连接
        # （客户端 Content-Length 对不上）也不交付坏音频。
        crc = 0
        total = 0
        for chunk in source:
            crc = zlib.crc32(chunk, crc)
            total += len(chunk)
            yield chunk
        if total != self.length or (crc & 0xFFFFFFFF) != self.crc32:
            raise RetrievalError(
                "交付过程中音频内容发生变化（长度或 CRC32 不符），传输已中断"
            )

    @property
    def source_label(self) -> str:
        if self.source == "live":
            return "现用卷"
        return f"快照包 {self.snapshot_id}"


# 同一快照包的拆包索引（gzip 流不支持随机 seek，列表刷新会频繁用到）：
# current 链接目标（含 mtime/size）不变即视为同一份内容；包被替换后自动失效。
_PACKAGE_CACHE: dict[tuple, "_SnapshotPackage"] = {}
_PACKAGE_CACHE_MAX = 2
_PACKAGE_CACHE_LOCK = threading.Lock()


def _package_key(current: dict) -> tuple:
    try:
        st = os.stat(current["path"])
    except OSError as exc:
        raise RetrievalError(
            f"快照包 {current['job_id']} 无法访问：{exc.strerror or exc}"
        ) from exc
    return (
        current["job_id"],
        os.path.realpath(current["path"]),
        st.st_mtime_ns,
        st.st_size,
    )


def _get_package(current: dict) -> "_SnapshotPackage":
    """取（并缓存已加载的）快照包；加载失败的结果不缓存。

    缓存键含发布包的真实路径+mtime+size：current 换包或包被改写后自动失效，
    不会把旧包内容当成当前包。返回的对象只读。
    """
    key = _package_key(current)
    with _PACKAGE_CACHE_LOCK:
        cached = _PACKAGE_CACHE.get(key)
        if cached is not None:
            return cached
    package = _SnapshotPackage(current)
    package.load()
    with _PACKAGE_CACHE_LOCK:
        existing = _PACKAGE_CACHE.get(key)
        if existing is not None:
            return existing
        if len(_PACKAGE_CACHE) >= _PACKAGE_CACHE_MAX:
            _PACKAGE_CACHE.pop(next(iter(_PACKAGE_CACHE)))
        _PACKAGE_CACHE[key] = package
    return package


# ---------- 列表 ----------


def list_recordings(
    storage: VolumeStorage, manager: SnapshotManager
) -> dict:
    """列出 index.vol 中已完成的录音，并标注现用卷/快照副本的可用性。

    只做边界检查（不逐条算 CRC），下载时再对选中录音做整段校验。
    """
    try:
        records, trailing = storage.read_complete_records()
        live_audio_size = storage.audio_file_size()
    except OSError as exc:
        raise RetrievalError(f"现用分卷无法读取：{exc}", status=503) from exc

    current = manager.current_snapshot()
    package: Optional[_SnapshotPackage] = None
    snapshot_info = None
    if current is not None:
        usable = True
        reason = None
        try:
            package = _get_package(current)
        except RetrievalError as exc:
            usable = False
            reason = exc.message
        snapshot_info = {
            "job_id": current["job_id"],
            "path": current["path"],
            "size": current["size"],
            "mtime": current["mtime"],
            "usable": usable,
            "reason": reason,
            "index_records": package.index_count if usable else None,
            "audio_bytes": package.audio_size if usable else None,
        }

    entries = []
    for position, (rec, raw) in enumerate(records):
        end = rec.offset + rec.length
        live_ok = end <= live_audio_size
        live_reason = None
        if not live_ok:
            live_reason = (
                f"现用音频卷读不全（需到第 {end} 字节，卷只有 {live_audio_size} 字节）"
            )

        snap_ok = False
        snap_reason = None
        if snapshot_info is None:
            snap_reason = "当前没有可下载的快照包"
        elif not snapshot_info["usable"]:
            snap_reason = f"快照包不可用：{snapshot_info['reason']}"
        else:
            assert package is not None
            pkg_raw = package.record_raw(position)
            if pkg_raw is None:
                snap_reason = "快照包索引里没有同序号记录"
            elif pkg_raw != raw:
                snap_reason = "快照包同序号索引记录与现用索引不相同"
            elif end > package.audio_size:
                snap_reason = "快照包音频读不全"
            else:
                snap_ok = True

        entries.append(
            {
                "position": position,
                "rec_id": rec.rec_id,
                "offset": rec.offset,
                "length": rec.length,
                "ts": rec.ts,
                "crc32": rec.crc32,
                "live_available": live_ok,
                "live_reason": live_reason,
                "snapshot_available": snap_ok,
                "snapshot_reason": snap_reason,
            }
        )

    return {
        "live": {
            "audio_path": storage.audio_path,
            "audio_size": live_audio_size,
            "index_records": len(records),
            "trailing_partial_bytes": trailing,
        },
        "snapshot": snapshot_info,
        "recordings": entries,
    }


# ---------- 取件 ----------


def prepare_download(
    storage: VolumeStorage, manager: SnapshotManager, position: int
) -> PreparedDownload:
    """选择来源并在返回前校验整段音频；失败抛 RetrievalError（含原因）。"""
    # 取件开始：先钉住当时的快照发布点，后续即使 current 被替换也不改用新包
    pinned = manager.current_snapshot()

    try:
        rec, raw = storage.read_record_at(position)
    except (FileNotFoundError, OSError) as exc:
        raise RetrievalError(f"现用索引卷无法读取：{exc}", status=503) from exc
    except IndexError as exc:
        raise RetrievalError(str(exc), status=404) from exc
    except ValueError as exc:
        raise RetrievalError(str(exc), status=409) from exc

    live = _LiveAudio(storage, rec)
    try:
        live.verify()
        return PreparedDownload(
            source="live",
            snapshot_id=None,
            rec=rec,
            length=rec.length,
            crc32=rec.crc32,
            _live=live,
        )
    except RetrievalError as live_exc:
        live_reason = live_exc.message

    if pinned is None:
        raise RetrievalError(
            f"现用音频卷不可用：{live_reason}；当前没有可下载的快照包",
            status=503,
        )

    try:
        package = _get_package(pinned)
        package.verify_copy(position, raw)
    except RetrievalError as snap_exc:
        raise RetrievalError(
            f"现用音频卷不可用：{live_reason}；"
            f"快照包 {pinned['job_id']} 不可用：{snap_exc.message}",
            status=503,
        ) from snap_exc

    return PreparedDownload(
        source="snapshot",
        snapshot_id=pinned["job_id"],
        rec=rec,
        length=rec.length,
        crc32=rec.crc32,
        _package=package,
    )
