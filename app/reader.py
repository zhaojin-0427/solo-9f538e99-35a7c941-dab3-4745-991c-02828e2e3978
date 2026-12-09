"""带字节计数的只读镜像访问层。

所有对分区镜像的读取都经过 :class:`CountingReader`，
计数器可在下载阶段随时查询实读字节数。

可选挂接按镜像文件名的累计实读额度账本（:class:`app.quota.QuotaRegistry`）：
每次 ``pread`` 在真正读盘前先向账本申报；额度不足时抛
:class:`~app.quota.QuotaExceeded`，本次读取不会发生。未挂接或该镜像未设上限
时行为与纯计数器完全一致。
"""
from __future__ import annotations

import threading
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO, Optional

if TYPE_CHECKING:
    from .quota import QuotaRegistry


class CountingReader:
    """对单个只读文件描述符做 pread，统计实读字节数，线程安全。"""

    def __init__(
        self,
        path: Path,
        quota: "Optional[QuotaRegistry]" = None,
        image_key: Optional[str] = None,
        job_id: str = "",
    ):
        # rb 打开，从不写入；镜像所在卷按只读使用
        self._fh: BinaryIO = open(path, "rb", buffering=0)
        self._lock = threading.Lock()
        self.bytes_read = 0
        self._quota = quota
        self._image_key = image_key
        self._job_id = job_id

    def pread(self, offset: int, size: int) -> bytes:
        # 先申报额度（原子判定+扣账），不足则 QuotaExceeded，读盘不发生。
        # 常规文件上 read(size) 对未越界请求返回恰好 size 字节，故申报额=实读额。
        charged = False
        if self._quota is not None and self._image_key is not None and size > 0:
            self._quota.charge(self._image_key, size, self._job_id)
            charged = True
        try:
            with self._lock:
                self._fh.seek(offset)
                data = self._fh.read(size)
                self.bytes_read += len(data)
        except BaseException:
            # 读盘失败（含作业拆除时描述符已关闭的竞争）：回退申报，账本只认实读。
            if charged and self._quota is not None and self._image_key is not None:
                self._quota.refund(self._image_key, size)
            raise
        if charged and len(data) < size and self._quota is not None and self._image_key is not None:
            self._quota.refund(self._image_key, size - len(data))
        return data

    def size(self) -> int:
        cur = self._fh.seek(0, 2)
        return cur

    def close(self) -> None:
        with self._lock:
            if not self._fh.closed:
                self._fh.close()

    def __enter__(self) -> "CountingReader":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
