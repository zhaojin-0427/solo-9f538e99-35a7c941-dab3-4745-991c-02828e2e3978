"""按镜像文件名的累计实读额度账本。

任务要求：对只读归档卷的反复读取设定**按镜像文件名**的累计实读上限，
同一镜像的并发取回共用一个账本；任何经过 :class:`~app.reader.CountingReader`
的实读（引导扇区/FAT/根目录/簇链/哈希/下载阶段，包括校验失败与客户端断开前
已完成的读取）都在读取发生前向账本申报并扣减。

关键语义：

* 申报（charge）是“先判定余量、再扣账、后读盘”的原子操作：余量不足时抛
  :class:`QuotaExceeded`，本次读取不会发出，因此正常运行期间
  ``charged_bytes <= limit_bytes`` 恒成立；
* 账本在进程内是权威值，同时按字节窗口原子落盘（tmp + ``os.replace``），
  服务被 ``SIGKILL`` 强停后重启可从磁盘恢复累计扣减；强停时最多丢失一个
  落盘窗口（默认 1 MiB，外加单次读取粒度）的未刷盘增量，远小于任务允许的
  2 MiB 偏差；
* 未设置上限的镜像（账本中没有账户或 ``limit_bytes is None``）完全不干预，
  行为与旧版计数服务一致，也不会创建任何状态文件。
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .config import QUOTA_FLUSH_BYTES, QUOTA_STATE_DIR

logger = logging.getLogger("app.quota")


class QuotaExceeded(Exception):
    """镜像累计实读将超过设定上限；触发时本次读盘被停止。"""

    def __init__(
        self,
        image: str,
        limit_bytes: int,
        charged_bytes: int,
        requested_bytes: int,
        job_id: str = "",
    ) -> None:
        self.image = image
        self.limit_bytes = limit_bytes
        self.charged_bytes = charged_bytes
        self.requested_bytes = requested_bytes
        self.job_id = job_id
        self.remaining_bytes = max(0, limit_bytes - charged_bytes)
        self.message = (
            f"镜像 {image} 的累计实读额度不足：上限 {limit_bytes} 字节"
            f"（{limit_bytes // 2 ** 20} MiB），已扣 {charged_bytes} 字节"
            f"（{charged_bytes / 2 ** 20:.3f} MiB），余量 "
            f"{limit_bytes - charged_bytes} 字节，本次申请读取 {requested_bytes} "
            f"字节；已停止读盘（作业 {job_id or '-'}）"
        )
        super().__init__(self.message)

    def to_dict(self) -> dict:
        return {
            "error": "quota_exceeded",
            "image": self.image,
            "job_id": self.job_id,
            "limit_bytes": self.limit_bytes,
            "charged_bytes": self.charged_bytes,
            "remaining_bytes": self.limit_bytes - self.charged_bytes,
            "requested_bytes": self.requested_bytes,
            "message": self.message,
        }


@dataclass
class _Account:
    key: str
    limit_bytes: Optional[int]
    charged_bytes: int = 0
    durable_bytes: int = 0          # 最近一次落盘时的 charged_bytes 快照
    updated_at: float = 0.0
    lock: threading.RLock = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.lock is None:
            # 可重入：管理方法可能在持锁期间调用 _snapshot_account 再取同一把锁
            self.lock = threading.RLock()


class QuotaRegistry:
    """进程级单例：镜像文件名 -> :class:`_Account`，状态持久化为单个 JSON。"""

    STATE_FILENAME = "quota_state.json"
    STATE_VERSION = 1

    def __init__(self, state_dir: Path, flush_bytes: int = QUOTA_FLUSH_BYTES) -> None:
        self._dir = Path(state_dir)
        self._path = self._dir / self.STATE_FILENAME
        self._flush_bytes = max(4096, int(flush_bytes))
        self._guard = threading.RLock()       # 保护 accounts 字典与加载/写盘
        self._write_lock = threading.Lock()  # 串行化原子写
        self._accounts: dict[str, _Account] = {}
        self._loaded = False

    # ------------------------------------------------------------ 持久化
    def _load_locked(self) -> None:
        """调用方持有 self._guard。惰性加载，文件不存在则保持空账本。"""
        if self._loaded:
            return
        self._loaded = True
        try:
            if not self._path.is_file():
                return
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            # 原子替换保证不会出现半截文件；真遇到损坏则备份后从空账开始，
            # 绝不让额度子系统拖垮取回服务。
            logger.warning("额度状态文件无法读取（%s），备份并从空账开始: %s", self._path, exc)
            try:
                backup = self._path.with_suffix(f".corrupt.{int(time.time())}.json")
                self._path.rename(backup)
            except OSError:
                pass
            return
        for key, rec in (raw.get("accounts") or {}).items():
            try:
                limit = rec.get("limit_bytes")
                charged = int(rec.get("charged_bytes", 0))
                limit = None if limit is None else int(limit)
            except (TypeError, ValueError):
                continue
            if charged < 0:
                charged = 0
            acc = _Account(key=key, limit_bytes=limit, charged_bytes=charged,
                           durable_bytes=charged, updated_at=float(rec.get("updated_at", 0.0)))
            self._accounts[key] = acc
        logger.info("已恢复额度账本：%d 个镜像账户 -> %s", len(self._accounts), self._path)

    def _snapshot_state_locked(self) -> dict:
        accounts: dict[str, dict] = {}
        for key, acc in self._accounts.items():
            with acc.lock:
                accounts[key] = {
                    "limit_bytes": acc.limit_bytes,
                    "charged_bytes": acc.charged_bytes,
                    "updated_at": acc.updated_at,
                }
        return {"version": self.STATE_VERSION, "accounts": accounts}

    def flush(self) -> None:
        """把当前全部账户原子落盘（作业结束/阈值/关停时调用）。"""
        with self._guard:
            self._load_locked()
            state = self._snapshot_state_locked()
            durables = {
                key: rec["charged_bytes"] for key, rec in state["accounts"].items()
            }
        # 写盘串行化；临时文件与目标同目录，os.replace 为原子操作。
        with self._write_lock:
            try:
                self._dir.mkdir(parents=True, exist_ok=True)
                tmp = self._dir / f".{self.STATE_FILENAME}.tmp.{os.getpid()}.{threading.get_ident()}"
                payload = json.dumps(state, ensure_ascii=False, indent=2).encode("utf-8")
                with open(tmp, "wb") as fh:
                    fh.write(payload)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp, self._path)
                try:
                    dfd = os.open(self._dir, os.O_RDONLY)
                    try:
                        os.fsync(dfd)
                    finally:
                        os.close(dfd)
                except OSError:
                    pass
            except OSError as exc:
                logger.warning("额度账本落盘失败（不影响本次进程内强制）: %s", exc)
                return
        # 落盘成功后推进 durable 水位（文件内容即该快照）。
        with self._guard:
            for key, durable in durables.items():
                acc = self._accounts.get(key)
                if acc is not None:
                    with acc.lock:
                        if durable > acc.durable_bytes:
                            acc.durable_bytes = durable

    # ------------------------------------------------------------ 记账
    def charge(self, image: str, size: int, job_id: str = "") -> None:
        """申报一次镜像实读 ``size`` 字节；超上限抛 :class:`QuotaExceeded`。"""
        if size <= 0:
            return
        with self._guard:
            self._load_locked()
            acc = self._accounts.get(image)
        if acc is None or acc.limit_bytes is None:
            return  # 未设限：完全沿用旧行为
        due_flush = False
        with acc.lock:
            if acc.charged_bytes + size > acc.limit_bytes:
                raise QuotaExceeded(
                    image, acc.limit_bytes, acc.charged_bytes, size, job_id
                )
            acc.charged_bytes += size
            acc.updated_at = time.time()
            if acc.charged_bytes - acc.durable_bytes >= self._flush_bytes:
                due_flush = True
        if due_flush:
            # 落盘在账户锁外进行，避免文件 I/O 阻塞其它镜像的读取申报。
            self.flush()

    def refund(self, image: str, size: int) -> None:
        """回退一笔已申报但实际未完成的读取（如读盘因关闭/错误失败）。"""
        if size <= 0:
            return
        with self._guard:
            self._load_locked()
            acc = self._accounts.get(image)
        if acc is None or acc.limit_bytes is None:
            return
        with acc.lock:
            acc.charged_bytes = max(0, acc.charged_bytes - size)
            acc.updated_at = time.time()

    # ------------------------------------------------------------ 管理 API
    def set_limit(
        self,
        image: str,
        limit_bytes: int,
        reset_charged: bool = False,
    ) -> dict:
        if limit_bytes < 0:
            raise ValueError("limit_bytes 不能为负")
        with self._guard:
            self._load_locked()
            acc = self._accounts.get(image)
            if acc is None:
                acc = _Account(key=image, limit_bytes=limit_bytes)
                self._accounts[image] = acc
            with acc.lock:
                acc.limit_bytes = limit_bytes
                if reset_charged:
                    acc.charged_bytes = 0
                    acc.durable_bytes = 0
                acc.updated_at = time.time()
            snap = self._snapshot_account(acc)
        self.flush()
        return snap

    def reset_charged(self, image: str) -> Optional[dict]:
        with self._guard:
            self._load_locked()
            acc = self._accounts.get(image)
            if acc is None:
                return None
            with acc.lock:
                acc.charged_bytes = 0
                acc.durable_bytes = 0
                acc.updated_at = time.time()
            snap = self._snapshot_account(acc)
        self.flush()
        return snap

    def delete(self, image: str) -> bool:
        with self._guard:
            self._load_locked()
            existed = self._accounts.pop(image, None) is not None
        if existed:
            self.flush()
        return existed

    def snapshot(self, image: str) -> Optional[dict]:
        with self._guard:
            self._load_locked()
            acc = self._accounts.get(image)
            return self._snapshot_account(acc) if acc is not None else None

    def list_snapshots(self) -> list[dict]:
        with self._guard:
            self._load_locked()
            return [self._snapshot_account(acc) for acc in self._accounts.values()]

    @staticmethod
    def _snapshot_account(acc: _Account) -> dict:
        with acc.lock:
            limit = acc.limit_bytes
            charged = acc.charged_bytes
            remaining = None if limit is None else limit - charged
            return {
                "image": acc.key,
                "enabled": limit is not None,
                # 主契约字段
                "limit_bytes": limit,
                "limit_mib": round(limit / 2 ** 20, 3) if limit is not None else None,
                "charged_bytes": charged,
                "charged_mib": round(charged / 2 ** 20, 3),
                "remaining_bytes": remaining,
                "remaining_mib": round(remaining / 2 ** 20, 3) if remaining is not None else None,
                # 常见别名，方便不同调用方按 used/balance/limit 习惯读取
                "used_bytes": charged,
                "deducted_bytes": charged,
                "read_bytes": charged,
                "used": charged,
                "charged": charged,
                "remaining": remaining,
                "balance_bytes": remaining,
                "limit": limit,
                "cap_bytes": limit,
                "commit_window_bytes": QUOTA_FLUSH_BYTES,
                "updated_at": acc.updated_at,
            }


# 进程级单例：目录来自环境变量 QUOTA_STATE_DIR（compose 挂命名卷 /state）。
QUOTA = QuotaRegistry(QUOTA_STATE_DIR)
