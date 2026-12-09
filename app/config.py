"""运行配置，全部来自环境变量，带安全默认值。"""
from __future__ import annotations

import os
from pathlib import Path

# 只允许从该只读目录下选择分区镜像
IMAGE_ROOT = Path(os.environ.get("IMAGE_ROOT", "/data")).resolve()

# 低读量档的唯一落盘临时区（compose 中挂 tmpfs/命名卷）
SPILL_DIR = Path(os.environ.get("SPILL_DIR", "/spill")).resolve()

# 按镜像文件名的累计实读额度账本持久化目录。
# compose 中挂独立命名卷 quota-state:/state，强停/重启后累计扣减不丢；
# 本地运行默认放在 SPILL_DIR/quota-state 下。
QUOTA_STATE_DIR = Path(
    os.environ.get("QUOTA_STATE_DIR", str(SPILL_DIR / "quota-state"))
).resolve()

# 额度账本落盘窗口（字节）：进程内扣减每满该值原子落盘一次。
# 服务被 SIGKILL 强停时，未落盘增量至多一个窗口 + 单次读取粒度，
# 任务约定强停偏差上限 2 MiB，默认 1 MiB 留有裕量。
QUOTA_FLUSH_BYTES = int(os.environ.get("QUOTA_FLUSH_BYTES", str(1 << 20)))

# 交织/哈希分块大小：1 MiB，保证常驻内存远低于 96 MiB
CHUNK_BYTES = int(os.environ.get("CHUNK_BYTES", 1 << 20))

# FAT 项按页读取，避免为少量簇链读整张 FAT
FAT_PAGE_BYTES = int(os.environ.get("FAT_PAGE_BYTES", 1 << 15))
