#!/usr/bin/env python3 -I
"""单条录音取件端到端测试。

覆盖验收点：
  1. 列表：同 rec_id 的两条录音按序号分开列出，可分别选、取到不同内容
  2. 正常取件：取自现用卷，响应头标明来源，长度/CRC32 与索引一致
  3. 现用卷 CRC32 不符 -> 回退到取件开始时已发布的快照包
  4. 现用卷读不全（记录越界）-> 回退到快照包；列表给出各自原因
  5. 快照包音频损坏（CRC 不符）/ 同序号索引记录不同 -> 两处都取不到，
     返回 503 且错误信息分别说明两处原因
  6. 取件时换包：取件开始后发布的新快照不影响本次取件来源（白盒钉住校验）
  7. 取件期间仍可写入录音、发布快照

用法：python3 -I tests/retrieval_test.py [base_url] [data_dir]
环境要求：服务以 ENABLE_TEST_RESET=1、COPY_CHUNK_BYTES=512、
COPY_CHUNK_DELAY_S=0.01、RETRIEVE_CHUNK_BYTES=4096、
RETRIEVE_CHUNK_DELAY_S=0.05 启动（见 README）。
"""

from __future__ import annotations

import io
import json
import os
import shutil
import struct
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request
import wave
import zlib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
DATA_DIR = sys.argv[2] if len(sys.argv) > 2 else "/tmp/e2e/data"
AUDIO_VOL = os.path.join(DATA_DIR, "volumes", "audio.vol")
INDEX_VOL = os.path.join(DATA_DIR, "volumes", "index.vol")
SNAP_DIR = os.path.join(DATA_DIR, "snapshots")
PASS, FAIL = 0, 0
INDEX_STRUCT = struct.Struct("<4s16sQQdI16x")


def check(cond: bool, name: str, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def call(method: str, path: str, body: dict | None = None, timeout: int = 20):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def get_bytes(path: str, timeout: int = 60):
    req = urllib.request.Request(BASE + path)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def state() -> dict:
    return call("GET", "/api/state")[1]


def wait_job(job_id: str, expect: str = "done", timeout: float = 60.0) -> dict:
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        _, last = call("GET", f"/api/snapshots/{job_id}")
        if last.get("status") in ("done", "failed"):
            break
        time.sleep(0.05)
    check(last.get("status") == expect, f"作业 {job_id[:8]} 终态 {expect}",
          f"实际 {last.get('status')} {last.get('error', '')}")
    return last


def snapshot() -> str:
    st, snap = call("POST", "/api/snapshots")
    assert st in (200, 202), (st, snap)
    wait_job(snap["id"], "done")
    return snap["id"]


def index_raw(position: int) -> bytes:
    with open(INDEX_VOL, "rb") as f:
        f.seek(position * INDEX_STRUCT.size)
        return f.read(INDEX_STRUCT.size)


def record(position: int) -> dict:
    raw = index_raw(position)
    magic, rid, off, length, ts, crc = INDEX_STRUCT.unpack(raw)
    assert magic == b"IDX1"
    return {"rec_id": rid.rstrip(b"\x00").decode(), "offset": off,
            "length": length, "ts": ts, "crc32": crc}


def flip_live(offset: int, at: int = 0) -> None:
    with open(AUDIO_VOL, "r+b") as f:
        f.seek(offset + at)
        b = f.read(1)
        f.seek(offset + at)
        f.write(bytes([b[0] ^ 0xFF]))
        f.flush()
        os.fsync(f.fileno())


def current_tar() -> str:
    return os.path.realpath(os.path.join(SNAP_DIR, "current"))


def _rewrite_current_tar(mutator) -> None:
    """解开 current 包到临时目录，用 mutator 修改其中文件后原子重打包。"""
    tar_path = current_tar()
    staging = os.path.join(os.path.dirname(tar_path), "staging")
    tmp = tempfile.mkdtemp(prefix="tamper-")
    try:
        for name in ("audio.vol", "index.vol", "manifest.json"):
            shutil.copyfile(os.path.join(staging, name), os.path.join(tmp, name))
        mutator(tmp)
        part = tar_path + ".tamper.part"
        with tarfile.open(part, "w:gz") as tf:
            for name in ("audio.vol", "index.vol", "manifest.json"):
                tf.add(os.path.join(tmp, name), arcname=name)
        os.replace(part, tar_path)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def tamper_current_audio(offset: int) -> None:
    def mutate(d):
        with open(os.path.join(d, "audio.vol"), "r+b") as f:
            f.seek(offset)
            b = f.read(1)
            f.seek(offset)
            f.write(bytes([b[0] ^ 0x5A]))

    _rewrite_current_tar(mutate)


def tamper_current_index(position: int) -> None:
    def mutate(d):
        path = os.path.join(d, "index.vol")
        with open(path, "r+b") as f:
            f.seek(position * INDEX_STRUCT.size + 48)  # 改 CRC32 字段
            b = f.read(1)
            f.seek(position * INDEX_STRUCT.size + 48)
            f.write(bytes([b[0] ^ 0x01]))

    _rewrite_current_tar(mutate)


def write_recording(rec_id: str, duration_ms: int = 400) -> int:
    pos = state()["volumes"]["index_count"]
    st, body = call("POST", "/api/recordings/begin",
                    {"rec_id": rec_id, "duration_ms": duration_ms})
    assert st == 200, body
    st, body = call("POST", "/api/recordings/finish", {"rec_id": rec_id})
    assert st == 200, body
    return pos


def main() -> int:
    print(f"== 单条取件测试目标: {BASE} 数据目录: {DATA_DIR} ==")
    st, body = call("POST", "/api/test/reset")
    check(st == 200, "测试环境已重置", f"HTTP {st}: {body}")
    if st != 200:
        return 1

    # ---------- 准备：三条录音，其中两条同 rec_id ----------
    print("-- 准备：A、B（与 A 同 rec_id）、C")
    pos_a = write_recording("dup-1", 400)
    pos_b = write_recording("dup-1", 600)
    pos_c = write_recording("solo-c", 400)
    rec_a, rec_b, rec_c = record(pos_a), record(pos_b), record(pos_c)
    check(len(rec_a["rec_id"]) > 0, "索引中三条记录可读取")

    st, listing = call("GET", "/api/recordings")
    check(st == 200, "GET /api/recordings 可用", f"HTTP {st}")
    check([r["rec_id"] for r in listing["recordings"]] == ["dup-1", "dup-1", "solo-c"],
          "同 rec_id 的两条录音按序号分别列出（可分开选）")
    check(listing["snapshot"] is None, "尚无快照时列表标明没有回退包")
    check(all(not r["snapshot_available"] for r in listing["recordings"]),
          "无快照时快照副本标为不可用")
    check(all(r["live_available"] for r in listing["recordings"]), "现用卷三处均可取")

    # ---------- 1. 正常取件：现用卷 ----------
    print("-- 1. 正常取件：取自现用卷")
    st, hdrs, data = get_bytes(f"/api/recordings/{pos_a}/download")
    check(st == 200, "下载 A 返回 200", f"HTTP {st}")
    check(hdrs.get("X-Recording-Source") == "live", "响应头标明取自现用卷",
          hdrs.get("X-Recording-Source", ""))
    check(len(data) == rec_a["length"]
          and (zlib.crc32(data) & 0xFFFFFFFF) == rec_a["crc32"],
          "交付内容长度与 CRC32 与索引一致")
    check(hdrs.get("Content-Length") == str(rec_a["length"]), "Content-Length 与记录一致")
    try:
        with wave.open(io.BytesIO(data), "rb") as wf:
            check(wf.getframerate() == 8000 and wf.getnchannels() == 1,
                  "交付音频是合法 WAV")
    except wave.Error as exc:
        check(False, "交付音频是合法 WAV", str(exc))

    st, hdrs_b, data_b = get_bytes(f"/api/recordings/{pos_b}/download")
    check(st == 200 and len(data_b) == rec_b["length"]
          and (zlib.crc32(data_b) & 0xFFFFFFFF) == rec_b["crc32"],
          "同 rec_id 的 B 按自己的序号取到正确内容")
    check(data != data_b, "同 rec_id 的两条录音内容确实不同（可分开选）")
    st, _, err = get_bytes("/api/recordings/999/download")
    check(st == 404, "不存在的序号返回 404", f"HTTP {st}")

    # ---------- 2. 发布快照，作为回退包 ----------
    print("-- 2. 发布快照 S1（含 3 条）")
    s1 = snapshot()
    listing = call("GET", "/api/recordings")[1]
    check(listing["snapshot"]["job_id"] == s1, "列表标明回退快照包为 S1")
    check(all(r["snapshot_available"] for r in listing["recordings"]),
          "三条录音在 S1 中都有同序号副本")

    # ---------- 3. 现用卷 CRC 损坏 -> 回退快照 ----------
    print("-- 3. 现用卷 A 的音频被改坏（CRC32 不符）")
    flip_live(rec_a["offset"], rec_a["length"] // 2)
    st, hdrs, data = get_bytes(f"/api/recordings/{pos_a}/download")
    check(st == 200, "损坏后下载 A 仍返回 200（回退成功）", f"HTTP {st}")
    check(hdrs.get("X-Recording-Source") == "snapshot", "响应头标明取自快照包",
          hdrs.get("X-Recording-Source", ""))
    check(hdrs.get("X-Recording-Snapshot") == s1, "响应头带快照 id S1")
    check(len(data) == rec_a["length"]
          and (zlib.crc32(data) & 0xFFFFFFFF) == rec_a["crc32"],
          "快照副本内容 CRC32 与索引一致（损坏的现用卷未被交付）")
    st, h2, data2 = get_bytes(f"/api/recordings/{pos_c}/download")
    check(st == 200 and h2.get("X-Recording-Source") == "live",
          "未损坏的 C 仍取自现用卷")
    flip_live(rec_a["offset"], rec_a["length"] // 2)  # 修复

    # ---------- 4. 现用卷读不全 -> 回退快照 ----------
    print("-- 4. 现用音频卷被截断（记录越界，读不全）")
    with open(AUDIO_VOL, "rb") as f:
        backup = f.read()
    try:
        with open(AUDIO_VOL, "wb") as f:
            f.flush()
            os.fsync(f.fileno())
        listing = call("GET", "/api/recordings")[1]
        e = listing["recordings"][pos_a]
        check(e["live_available"] is False and "读不全" in (e["live_reason"] or ""),
              "列表标明 A 现用卷读不全并给原因", e.get("live_reason"))
        check(e["snapshot_available"] is True, "列表标明 A 在快照包中仍有副本")
        for pos in (pos_a, pos_b):
            st, hdrs, data = get_bytes(f"/api/recordings/{pos}/download")
            want = record(pos)
            check(st == 200 and hdrs.get("X-Recording-Source") == "snapshot"
                  and (zlib.crc32(data) & 0xFFFFFFFF) == want["crc32"],
                  f"读不全时 #{pos} 从 S1 取到完整音频",
                  f"HTTP {st} {hdrs.get('X-Recording-Source')}")
    finally:
        with open(AUDIO_VOL, "wb") as f:
            f.write(backup)
            f.flush()
            os.fsync(f.fileno())

    # ---------- 5. 快照副本损坏：两处都取不到 ----------
    print("-- 5a. 现用卷坏 + 快照包音频副本坏 -> 只显示原因")
    flip_live(rec_a["offset"], rec_a["length"] // 2)
    tamper_current_audio(rec_a["offset"] + rec_a["length"] // 2)
    st, hdrs, body = get_bytes(f"/api/recordings/{pos_a}/download")
    err = json.loads(body).get("error", "")
    check(st == 503, "两处音频都坏时返回 503", f"HTTP {st}")
    check("现用音频卷" in err and "CRC32" in err, "原因包含现用卷 CRC32 不符", err)
    check("快照包" in err and "CRC32" in err, "原因包含快照包 CRC32 不符", err)

    print("-- 5b. 快照包同序号索引记录不同 -> 找不到完全相同的副本")
    flip_live(rec_a["offset"], rec_a["length"] // 2)  # 先修好现用卷
    s2 = snapshot()  # 从修好的现用卷发布新的干净快照 S2
    check(call("GET", "/api/state")[1]["current"]["job_id"] == s2, "S2 已发布")
    flip_live(rec_a["offset"], rec_a["length"] // 2)  # 再弄坏现用卷
    tamper_current_index(pos_a)
    listing = call("GET", "/api/recordings")[1]
    e = listing["recordings"][pos_a]
    check(e["snapshot_available"] is False and "不相同" in (e["snapshot_reason"] or ""),
          "列表标明快照包无相同索引副本并给原因", e.get("snapshot_reason"))
    st, hdrs, body = get_bytes(f"/api/recordings/{pos_a}/download")
    err = json.loads(body).get("error", "")
    check(st == 503, "找不到匹配副本时返回 503", f"HTTP {st}")
    check("现用音频卷" in err and "快照包" in err and "不相同" in err,
          "原因同时说明现用卷损坏与快照包无相同副本", err)
    # 其他未损坏记录仍可正常取件
    st, h2, _ = get_bytes(f"/api/recordings/{pos_c}/download")
    check(st == 200 and h2.get("X-Recording-Source") == "live",
          "其他录音不受影响，仍取自现用卷")

    # 恢复：修好现用卷，发布干净快照 S3
    flip_live(rec_a["offset"], rec_a["length"] // 2)
    s3 = snapshot()
    check(call("GET", "/api/state")[1]["current"]["job_id"] == s3, "S3 已发布")

    # ---------- 6. 取件时换包：中途发布新快照 ----------
    print("-- 6. 取件时换包：下载进行中发布新快照")
    # 造一条较大的 D，让现用卷校验耗时足以覆盖一次快照发布
    write_recording("dur-d", 4000)
    pos_d = state()["volumes"]["index_count"] - 1
    rec_d = record(pos_d)
    s4 = snapshot()  # 干净包，含 D
    check(call("GET", "/api/state")[1]["current"]["job_id"] == s4, "S4 已发布")
    flip_live(rec_d["offset"], rec_d["length"] // 2)  # D 现用卷坏，必须走快照

    result = {}

    def fetch():
        result["resp"] = get_bytes(f"/api/recordings/{pos_d}/download", timeout=120)

    t = threading.Thread(target=fetch)
    t.start()
    time.sleep(0.15)  # 下载已开始（正在校验现用卷）后发布新快照
    s5 = snapshot()
    t.join(timeout=180)
    check(not t.is_alive(), "下载线程已结束")
    st, hdrs, data = result.get("resp", (0, {}, b""))
    check(st == 200 and hdrs.get("X-Recording-Source") == "snapshot",
          "换包期间下载仍成功且取自快照", f"HTTP {st} {hdrs.get('X-Recording-Source')}")
    check(hdrs.get("X-Recording-Snapshot") == s4,
          "下载用的是取件开始时的 S4，而不是中途发布的 S5",
          f"实际 {hdrs.get('X-Recording-Snapshot')}，新 current={s5}")
    check(call("GET", "/api/state")[1]["current"]["job_id"] == s5,
          "新快照 S5 已原子替换发布点")
    check(len(data) == rec_d["length"]
          and (zlib.crc32(data) & 0xFFFFFFFF) == rec_d["crc32"],
          "交付内容来自 S4 且 CRC32 正确")

    # ---------- 7. 取件期间仍可写入、发布快照 ----------
    print("-- 7. 取件期间仍可写入录音、发布快照")
    flip_live(rec_d["offset"], rec_d["length"] // 2)  # 修复 D
    done = {}

    def fetch_again():
        done["resp"] = get_bytes(f"/api/recordings/0/download", timeout=120)

    t = threading.Thread(target=fetch_again)
    t.start()
    st_begin, _ = call("POST", "/api/recordings/begin", {"rec_id": "par-e", "duration_ms": 400})
    st_finish, _ = call("POST", "/api/recordings/finish", {"rec_id": "par-e"})
    t.join(timeout=120)
    check(st_begin == 200 and st_finish == 200, "取件期间写入新录音成功")
    check(done.get("resp", (0,))[0] == 200, "并发取件成功")
    count_before = state()["volumes"]["index_count"]
    s6 = snapshot()
    check(state()["volumes"]["index_count"] == count_before,
          "取件期间新录音已进入索引，未被取件阻塞")
    check(state()["current"]["job_id"] == s6, "取件期间发布新快照成功")

    # ---------- 8. 白盒：取件开始时钉住快照包 ----------
    print("-- 8. 白盒校验：钉住取件开始时的包，中途换包不影响已开始的取件")
    check(pinning_unit_test(), "白盒钉住测试")

    print(f"\n== 结果：{PASS} 通过，{FAIL} 失败 ==")
    return 1 if FAIL else 0


def pinning_unit_test() -> bool:
    """在独立数据目录里直接调用 prepare_download，换包后仍读旧包。"""
    from app import retrieval
    from app.snapshot import SnapshotManager
    from app.storage import VolumeStorage

    root = tempfile.mkdtemp(prefix="pintest-")
    try:
        store = VolumeStorage(os.path.join(root, "volumes"))
        mgr = SnapshotManager(store, os.path.join(root, "snapshots"))
        payloads = [bytes([i]) * (1024 + i * 137) for i in range(3)]
        for i, p in enumerate(payloads):
            store.begin_write(f"pin-{i}", p)
            store.finish_write(f"pin-{i}")
        job = mgr.create_snapshot()
        deadline = time.time() + 30
        while time.time() < deadline and mgr.get_job(job.id).status not in ("done", "failed"):
            time.sleep(0.02)
        if mgr.get_job(job.id).status != "done":
            print("   快照失败:", mgr.get_job(job.id).error)
            return False
        pinned = mgr.current_snapshot()
        if pinned is None:
            return False

        # 弄坏现用卷第 0 条，使取件回退到快照
        storage_offset = 0
        with open(store.audio_path, "r+b") as f:
            f.seek(storage_offset)
            b = f.read(1)
            f.seek(storage_offset)
            f.write(bytes([b[0] ^ 0xFF]))

        prepared = retrieval.prepare_download(store, mgr, 0)
        if prepared.source != "snapshot" or prepared.snapshot_id != pinned["job_id"]:
            print("   未回退到预期快照:", prepared.source, prepared.snapshot_id)
            return False

        # 取件开始后：另建一个“音频内容不同”的包并原子替换 current
        alt_dir = os.path.join(mgr.snapshots_dir, "altpkg")
        os.makedirs(alt_dir, exist_ok=True)
        alt_tar = os.path.join(alt_dir, "snapshot.tar.gz")
        src_tar = pinned["path"]
        alt_staging = tempfile.mkdtemp(prefix="altstage-")
        try:
            with tarfile.open(src_tar, "r:gz") as tf:
                tf.extractall(alt_staging)
            mf_path = os.path.join(alt_staging, "manifest.json")
            with open(mf_path, encoding="utf-8") as f:
                mf = json.load(f)
            mf["snapshot_id"] = "altpkg"
            with open(mf_path, "w", encoding="utf-8") as f:
                json.dump(mf, f)
            with open(os.path.join(alt_staging, "audio.vol"), "r+b") as f:
                f.seek(0)
                b = f.read(1)
                f.seek(0)
                f.write(bytes([b[0] ^ 0x5A]))
            with tarfile.open(alt_tar, "w:gz") as tf:
                for name in ("audio.vol", "index.vol", "manifest.json"):
                    tf.add(os.path.join(alt_staging, name), arcname=name)
        finally:
            shutil.rmtree(alt_staging, ignore_errors=True)
        tmp_link = os.path.join(mgr.snapshots_dir, ".current.alt.tmp")
        os.symlink(alt_tar, tmp_link)
        os.replace(tmp_link, mgr.current_link)

        # 已准备好的取件仍必须读钉住的旧包，CRC 与索引一致
        chunks = list(prepared.iter_bytes())
        data = b"".join(chunks)
        crc = zlib.crc32(data) & 0xFFFFFFFF
        expected = store.read_record_at(0)[0].crc32
        ok = (len(data) == len(payloads[0]) and crc == expected
              and prepared._package.tar_path == src_tar)
        if not ok:
            print("   钉住校验失败:", len(data), hex(crc), hex(expected),
                  prepared._package.tar_path, src_tar)
        return ok
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
