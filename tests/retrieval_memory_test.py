#!/usr/bin/env python3 -I
"""单条取件内存不随录音长度增长的验证（白盒，tracemalloc）。

对同一份数据分别取“现用卷”和“快照包”两个来源，测量
prepare_download()（整段 CRC 校验）+ 完整流式读取 的 Python 堆峰值增量；
录音长度扩大 8 倍，峰值应基本持平（固定 RETRIEVE_CHUNK 缓冲 + tar 流式读取）。

用法：python3 -I tests/retrieval_memory_test.py [work_dir]
"""

from __future__ import annotations

import os
import shutil
import sys
import time
import tracemalloc

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import retrieval  # noqa: E402
from app.snapshot import SnapshotManager  # noqa: E402
from app.storage import VolumeStorage  # noqa: E402


def build(data_dir: str, payload: bytes) -> tuple[VolumeStorage, SnapshotManager]:
    shutil.rmtree(data_dir, ignore_errors=True)
    storage = VolumeStorage(os.path.join(data_dir, "volumes"))
    storage.begin_write("mem-rec", payload)
    storage.finish_write("mem-rec")
    manager = SnapshotManager(storage, os.path.join(data_dir, "snapshots"))
    job = manager.create_snapshot()
    deadline = time.time() + 60
    while time.time() < deadline:
        if manager.get_job(job.id).status in ("done", "failed"):
            break
        time.sleep(0.05)
    assert manager.get_job(job.id).status == "done", manager.get_job(job.id).error
    return storage, manager


def measure(data_dir: str, payload: bytes, source: str) -> int:
    storage, manager = build(data_dir, payload)
    if source == "snapshot":
        # 改坏现用卷首字节，迫使取件回退到快照包（内容仍按索引 CRC 校验）
        with open(storage.audio_path, "r+b") as f:
            b = f.read(1)
            f.seek(0)
            f.write(bytes([b[0] ^ 0xFF]))
    tracemalloc.start()
    base, _ = tracemalloc.get_traced_memory()
    prepared = retrieval.prepare_download(storage, manager, 0)
    total = 0
    for chunk in prepared.iter_bytes():
        total += len(chunk)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert prepared.source == source, prepared.source
    assert total == len(payload) and prepared.rec.crc32 == storage.read_record_at(0)[0].crc32
    return peak - base


def main() -> int:
    root = sys.argv[1] if len(sys.argv) > 1 else "/tmp/retrieval-memtest"
    print(f"RETRIEVE_CHUNK = {retrieval.READ_CHUNK} 字节\n")
    small = bytes((i * 13 + 7) & 0xFF for i in range(256 * 1024))
    big = concat_repeat(small, 8)
    results = {}
    for source in ("live", "snapshot"):
        for tag, payload in (("小", small), ("大", big)):
            peak = measure(os.path.join(root, f"{source}-{tag}"),
                           payload, source)
            results[(source, tag)] = (len(payload), peak)
            print(f"{source:8s} {tag}录音 {len(payload):>9,} 字节  "
                  f"取件堆峰值增量 {peak:>8,} 字节")
    ok = True
    for source in ("live", "snapshot"):
        size_s, peak_s = results[(source, "小")]
        size_b, peak_b = results[(source, "大")]
        ratio = size_b / size_s
        ok = ok and peak_b <= peak_s * 2 + retrieval.READ_CHUNK
        print(f"  -> {source}: 长度扩大 {ratio:.1f} 倍，峰值变化 "
              f"{peak_b / max(peak_s, 1):.2f} 倍")
    print("\n✅ 通过：取件内存不随录音长度线性增长" if ok else
          "\n❌ 失败：取件峰值随录音长度明显增长")
    return 0 if ok else 1


def concat_repeat(blob: bytes, times: int) -> bytes:
    # 随机化内容使 WAV 似的数据不可压缩？此处只需长度验证，重复即可
    return blob * times


if __name__ == "__main__":
    sys.exit(main())
