#!/usr/bin/env python3
"""额度账本端到端验收（纯标准库）。

覆盖任务要求的全部场景：

  concurrent   对运行中的服务（默认 http://127.0.0.1:8000，即 compose 映射）：
                 * 按镜像 recorder.img 设定 292 MiB 上限并从空账开始；
                 * 同一时刻并发提交 low-io 与 zero-tmp 两档取回；
                 * 两份 WAV 拆出的左右 PCM 均与 data/recorder.json 原始摘要一致；
                 * 额度 API 的已扣/余量恒等，且已扣 == 两个作业实读之和；
                 * 校验额度 API 的多前缀别名与参数校验。

  exhaust      小额度下验证：响应头发出前的额度耗尽返回 429 quota_exceeded，
                 已开始的 zero-tmp 下载在额度耗尽时中断、客户端可识别失败，
                 /counters/{job_id} 标明限额原因。

  kill-local   本机编排（不需要 Docker）：自行拉起 uvicorn 子进程，
                 跑 concurrent 场景 -> 清零空账 -> zero-tmp 下载约半份 WAV 时
                 SIGKILL 强停 -> 用同一状态目录/原数据卷重启 -> 查询持久化已扣
                 -> 重发同档请求，验证跨重启累计不超 292 MiB、强停偏差 <=2 MiB、
                 重发作业以 quota_exceeded 终态失败且客户端识别断流。

用法：
  python3 tests/quota_acceptance.py concurrent [--base http://127.0.0.1:8000]
  python3 tests/quota_acceptance.py exhaust    [--base http://127.0.0.1:8000]
  python3 tests/quota_acceptance.py kill-local [--port 8011]
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import wave
from array import array
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(os.environ.get("DATA_DIR", str(ROOT / "data")))
META = json.loads((DATA / "recorder.json").read_text(encoding="utf-8"))
OUT = ROOT / "test_out"
OUT.mkdir(parents=True, exist_ok=True)

MIB = 1 << 20
CAP_292 = 292 * MIB
WAV_TOTAL = 44 + 2 * META["pcm_bytes_per_channel"]
IMAGE = "recorder.img"

PASS = 0
FAIL = 0
LINES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    global PASS, FAIL
    if cond:
        PASS += 1
        line = f"PASS  {name} {detail}"
    else:
        FAIL += 1
        line = f"FAIL  {name} {detail}"
    LINES.append(line)
    print(line, flush=True)
    return cond


def write_report(tag: str) -> None:
    path = OUT / f"quota_{tag}_result.txt"
    path.write_text("\n".join(LINES) + f"\n\n{PASS} passed, {FAIL} failed\n", encoding="utf-8")
    print(f"\n报告已写入 {path}")


# ---------------------------------------------------------------- HTTP 基础


def _request(base: str, method: str, path: str, payload: dict | None = None,
             timeout: int = 120):
    url = base.rstrip("/") + path
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
            try:
                body = json.loads(raw.decode())
            except Exception:
                body = None
            return resp.status, hdrs, body, raw
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            body = json.loads(raw.decode())
        except Exception:
            body = None
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, body, raw


def quota_set(base: str, limit_bytes: int, reset: bool = True,
              image: str = IMAGE) -> dict:
    code, _h, body, _raw = _request(
        base, "PUT", f"/quota/{image}",
        {"limit_bytes": limit_bytes, "reset": reset},
    )
    assert code == 200, f"PUT /quota 失败 code={code} body={body}"
    return body


def quota_get(base: str, image: str = IMAGE, prefix: str = "/quota") -> dict:
    code, _h, body, _raw = _request(base, "GET", f"{prefix}/{image}")
    assert code == 200, f"GET quota 失败 code={code}"
    return body


def counters(base: str, job_id: str) -> dict:
    code, _h, body, _raw = _request(base, "GET", f"/counters/{job_id}")
    assert code == 200, f"counters 失败 code={code}"
    return body


def base_payload(mode: str) -> dict:
    return {
        "image": IMAGE,
        "left_name": META["left"]["name83"],
        "right_name": META["right"]["name83"],
        "left_sha256": META["left"]["sha256"],
        "right_sha256": META["right"]["sha256"],
        "sample_rate": META["sample_rate"],
        "mode": mode,
    }


def verify_wav(blob: bytes, tag: str) -> None:
    pcm = META["pcm_bytes_per_channel"]
    check(f"{tag}: WAV 长度 {WAV_TOTAL}", len(blob) == WAV_TOTAL, f"got {len(blob)}")
    try:
        with wave.open(io.BytesIO(blob), "rb") as wf:
            params_ok = (
                wf.getnchannels() == 2 and wf.getsampwidth() == 2
                and wf.getframerate() == META["sample_rate"]
                and wf.getnframes() == pcm // 2
            )
            frames = wf.readframes(wf.getnframes())
        check(f"{tag}: WAV 参数(2ch/16bit/{META['sample_rate']}Hz)", params_ok)
    except Exception as exc:
        check(f"{tag}: WAV 可解析", False, repr(exc))
        return
    st = array("h")
    st.frombytes(frames)
    left = array("h", st[0::2]).tobytes()
    right = array("h", st[1::2]).tobytes()
    hl = hashlib.sha256(left).hexdigest()
    hr = hashlib.sha256(right).hexdigest()
    check(f"{tag}: 左声道 PCM 原始摘要核验", hl == META["left"]["sha256"], hl[:16])
    check(f"{tag}: 右声道 PCM 原始摘要核验", hr == META["right"]["sha256"], hr[:16])
    check(f"{tag}: 左右声道互不相同", left != right)


# ---------------------------------------------------------------- 场景 A：并发两档

def run_concurrent_phase(base: str, rep_tag: str = "concurrent",
                         cap: int = CAP_292) -> dict:
    print("\n== A. 设定 292 MiB 上限并从空账并发提交两档 ==")
    q = quota_set(base, cap, reset=True)
    check("A. PUT /quota 292MiB 返回 limit_bytes", q["limit_bytes"] == cap,
          f"{q['limit_bytes']} ({q.get('limit_mib')} MiB)")
    check("A. 空账 charged=0", q["charged_bytes"] == 0, str(q["charged_bytes"]))
    check("A. 空账 remaining=上限", q["remaining_bytes"] == cap, str(q.get("remaining_bytes")))

    q0 = quota_get(base)
    check("A. GET /quota 字段一致",
          q0["charged_bytes"] == 0 and q0["remaining_bytes"] == cap
          and q0["limit_bytes"] == cap, json.dumps(q0, ensure_ascii=False))
    qa = quota_get(base, prefix="/quotas")
    check("A. /quotas 别名可查同一账本", qa["charged_bytes"] == 0 and qa["limit_bytes"] == cap)
    qa2 = quota_get(base, prefix="/api/quota")
    check("A. /api/quota 别名可查同一账本", qa2["charged_bytes"] == 0)

    # 缺上限参数必须 400，且不产生账户
    code, _h, err, _r = _request(base, "PUT", f"/quota/{IMAGE}", {})
    check("A. 缺 limit 参数返回 400", code == 400, f"code={code} err={err}")

    # POST /quota/{image}/reset 清零已扣、保留上限（独立端点，曾有自锁死锁回归）
    code, _h, rb, _r = _request(base, "POST", f"/quota/{IMAGE}/reset")
    check("A. POST /reset 清零已扣且上限保留",
          code == 200 and rb and rb.get("charged_bytes") == 0
          and rb.get("limit_bytes") == cap, f"code={code} body={str(rb)[:160]}")
    code, _h, _rb, _r = _request(base, "POST", "/quota/no-such-img.img/reset")
    check("A. 对未设限镜像 reset 返回 404", code == 404, f"code={code}")

    results: dict[str, dict] = {}
    errors: dict[str, Exception] = {}
    barrier = threading.Barrier(2)

    def worker(mode: str) -> None:
        payload = base_payload(mode)
        body = json.dumps(payload).encode()
        req = urllib.request.Request(
            base + "/retrieve", data=body,
            headers={"Content-Type": "application/json"}, method="POST",
        )
        barrier.wait(timeout=30)  # 两份请求同一刻发出，真正共用上限并发
        t0 = time.time()
        try:
            with urllib.request.urlopen(req, timeout=900) as resp:
                blob = resp.read()
                results[mode] = {
                    "status": resp.status,
                    "job_id": resp.headers.get("x-job-id"),
                    "blob": blob,
                    "elapsed": time.time() - t0,
                }
        except Exception as exc:  # noqa: BLE001
            errors[mode] = exc

    t_l = threading.Thread(target=worker, args=("low-io",))
    t_z = threading.Thread(target=worker, args=("zero-tmp",))
    t_l.start(); t_z.start(); t_l.join(); t_z.join()

    for mode in ("low-io", "zero-tmp"):
        check(f"A. {mode} 并发取回 HTTP 200", mode in results and results[mode]["status"] == 200,
              str(errors.get(mode) or (results.get(mode, {}) or {}).get("status")))
        if mode in errors:
            print(f"   {mode} 异常: {errors[mode]!r}")
            continue
        r = results[mode]
        check(f"A. {mode} 返回完整 WAV {WAV_TOTAL} 字节",
              len(r["blob"]) == WAV_TOTAL, f"got {len(r['blob'])}")
        (OUT / f"quota_{mode.replace('-', '_')}.wav").write_bytes(r["blob"])
        verify_wav(r["blob"], f"A.{mode}")
        check(f"A. {mode} 返回 X-Job-Id", bool(r["job_id"]), str(r["job_id"]))

    if "low-io" in results and "zero-tmp" in results:
        same = results["low-io"]["blob"] == results["zero-tmp"]["blob"]
        check("A. 两档 WAV 字节级完全一致", same)

    # 作业记账与额度恒等
    jobs: dict[str, dict] = {}
    for mode in ("low-io", "zero-tmp"):
        jid = results.get(mode, {}).get("job_id")
        if not jid:
            continue
        j = counters(base, jid)
        jobs[mode] = j
        check(f"A. {mode} 作业终态 succeeded", j["status"] == "succeeded",
              f"{j['status']} {j.get('detail','')}")
        check(f"A. {mode} 作业带 quota 段", bool(j.get("quota")), json.dumps(j.get("quota"), ensure_ascii=False)[:200])
        print(f"   {mode} job={jid} 实读={j['image_bytes_read']} "
              f"({j['image_bytes_read_mib']} MiB) 发送={j['body_bytes_served']}")

    qf = quota_get(base)
    charged = qf["charged_bytes"]
    check("A. 并发后已扣 <= 292 MiB 上限", charged <= cap,
          f"charged={charged} ({charged / MIB:.3f} MiB) cap=292 MiB")
    check("A. 余量恒等 remaining == limit - charged",
          qf["remaining_bytes"] == cap - charged,
          f"remaining={qf['remaining_bytes']}")
    check("A. 已扣为真实全量实读（约 288.4 MiB）",
          280 * MIB < charged < 290 * MIB, f"{charged / MIB:.3f} MiB")
    if len(jobs) == 2:
        sum_reads = jobs["low-io"]["image_bytes_read"] + jobs["zero-tmp"]["image_bytes_read"]
        check("A. 额度已扣 == 两作业镜像实读之和（所有读取均计入）",
              charged == sum_reads,
              f"quota.charged={charged} ({charged / MIB:.4f} MiB) vs "
              f"jobs={sum_reads} ({sum_reads / MIB:.4f} MiB)")
        slack = cap - charged
        check("A. 292 MiB 对两档总需求留有正余量（两作业均成功）", slack > 0,
              f"slack={slack} 字节 ({slack / MIB:.3f} MiB)")
    print(f"   额度终态: {json.dumps(qf, ensure_ascii=False)}")
    return {"quota": qf, "jobs": jobs, "results": results}


# ---------------------------------------------------------------- 场景 C：小额度耗尽

def run_exhaust_phase(base: str) -> None:
    print("\n== C. 小额度：校验/构建阶段 429 与下载阶段断流 ==")
    # C1: 8 MiB 上限，low-io 在单遍构建中耗尽 -> 响应头未发出 -> 429
    quota_set(base, 8 * MIB, reset=True)
    code, _h, err, _r = _request(base, "POST", "/retrieve", base_payload("low-io"), timeout=300)
    check("C1. 额度不足 low-io 返回 429", code == 429, f"code={code} err={str(err)[:200]}")
    detail = err.get("detail") if isinstance(err, dict) else None
    check("C1. 429 结构化 error=quota_exceeded",
          isinstance(detail, dict) and detail.get("error") == "quota_exceeded",
          str(detail)[:220])
    jid = detail.get("job_id") if isinstance(detail, dict) else None
    check("C1. 错误体携带 job_id", bool(jid), str(jid))
    if jid:
        for _ in range(20):
            j = counters(base, jid)
            if j["status"] != "running":
                break
            time.sleep(0.5)
        check("C1. 作业查询标明限额原因 status=quota_exceeded",
              j["status"] == "quota_exceeded" and "额度" in j.get("detail", ""),
              f"{j['status']} {j.get('detail','')[:160]}")
        check("C1. 限额作业 image_bytes_read 已记账", j["image_bytes_read"] > 0,
              str(j["image_bytes_read"]))
    q = quota_get(base)
    check("C1. 账本已扣不超过 8 MiB", q["charged_bytes"] <= 8 * MIB,
          f"{q['charged_bytes'] / MIB:.3f} MiB")

    # C2: 120 MiB 上限，zero-tmp 第一遍约 96.2 MiB 通过，第二遍流式中耗尽
    quota_set(base, 120 * MIB, reset=True)
    payload = json.dumps(base_payload("zero-tmp")).encode()
    conn = http.client.HTTPConnection(base.replace("http://", ""), timeout=180)
    conn.request("POST", "/retrieve", body=payload,
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    jid2 = resp.getheader("X-Job-Id")
    check("C2. 流式请求先返回 200（响应头已开始）", resp.status == 200, str(resp.status))
    check("C2. 返回 X-Job-Id", bool(jid2), str(jid2))
    got = 0
    client_err = ""
    try:
        while True:
            chunk = resp.read(1 << 20)
            if not chunk:
                break
            got += len(chunk)
    except Exception as exc:  # noqa: BLE001  截断/重置即客户端识别到失败
        client_err = repr(exc)
    conn.close()
    check("C2. 下载在额度处中断（客户端识别失败：异常或明显短于 WAV）",
          bool(client_err) or got < WAV_TOTAL,
          f"got={got} ({got / MIB:.1f} MiB) err={client_err[:120]}")
    print(f"   C2 客户端实收 {got} 字节；异常: {client_err[:160]}")

    j2 = None
    for _ in range(40):
        j2 = counters(base, jid2)
        if j2["status"] != "running":
            break
        time.sleep(0.5)
    check("C2. 作业终态 quota_exceeded 且 detail 标明限额",
          j2 and j2["status"] == "quota_exceeded" and "额度" in j2.get("detail", ""),
          f"{j2['status'] if j2 else None} {j2.get('detail','')[:180] if j2 else ''}")
    q2 = quota_get(base)
    check("C2. 账本已扣 <= 120 MiB", q2["charged_bytes"] <= 120 * MIB,
          f"{q2['charged_bytes'] / MIB:.3f} MiB")
    check("C2. 流式作业实读约 120 MiB 量级（含第一遍）",
          j2 and 110 * MIB < j2["image_bytes_read"] <= 120 * MIB + 4096,
          f"{j2['image_bytes_read'] / MIB:.3f} MiB" if j2 else "")
    # 恢复任务规定的 292 MiB 空账状态，方便后续人工/外部核验
    quota_set(base, CAP_292, reset=True)


# ---------------------------------------------------------------- 场景 B：强停 + 重启

def _wait_health(base: str, timeout: float = 40.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            code, _h, body, _r = _request(base, "GET", "/health", timeout=5)
            if code == 200 and body and body.get("status") == "ok":
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def _half_download_and_kill(base: str, proc: subprocess.Popen,
                            tmpdir: Path) -> dict:
    """在 zero-tmp 下载约半份 WAV 时由调用方强停；返回强停前观测值。"""
    payload = json.dumps(base_payload("zero-tmp")).encode()
    host_port = base.replace("http://", "")
    conn = http.client.HTTPConnection(host_port, timeout=180)
    conn.request("POST", "/retrieve", body=payload,
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    jid = resp.getheader("X-Job-Id")
    check("B1. 强停场景 zero-tmp 返回 200 + X-Job-Id",
          resp.status == 200 and bool(jid), f"status={resp.status} jid={jid}")
    if resp.status != 200 or not jid:
        body = resp.read()[:300]
        conn.close()
        raise RuntimeError(f"强停场景下载未能开始: status={resp.status} body={body!r}")

    target = WAV_TOTAL // 2
    got = 0
    last_chunk = b""
    while got < target:
        chunk = resp.read(1 << 20)
        if not chunk:
            break
        got += len(chunk)
        last_chunk = chunk
    check("B1. 已下载约半份 WAV（>= 1/2 且 < 2/3）",
          WAV_TOTAL // 2 <= got < 2 * WAV_TOTAL // 3,
          f"got={got} ({got / MIB:.2f} MiB) target={target / MIB:.2f} MiB")

    # 强停前最后一次观测：作业实时实读与额度已扣（进程内权威值）
    j_before = counters(base, jid)
    r1_live = j_before.get("image_bytes_read_live", j_before.get("image_bytes_read", 0))
    q_before = quota_get(base)
    charged_live = q_before["charged_bytes"]
    print(f"   强停前: jid={jid} 下载={got / MIB:.2f} MiB "
          f"作业实读live={r1_live / MIB:.3f} MiB 额度已扣={charged_live / MIB:.3f} MiB")

    # 强停服务（SIGKILL，等价 docker compose kill / docker kill）
    proc.kill()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    try:
        conn.close()
    except Exception:
        pass
    return {"jid": jid, "served": got, "r1_live": r1_live,
            "charged_live": charged_live, "q_before": q_before}


def _resend_after_restart(base: str, jid_prev: str) -> dict:
    """重启后重发同档请求，读到底/出错；再查作业终态与额度。"""
    payload = json.dumps(base_payload("zero-tmp")).encode()
    conn = http.client.HTTPConnection(base.replace("http://", ""), timeout=240)
    t0 = time.time()
    conn.request("POST", "/retrieve", body=payload,
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    jid2 = resp.getheader("X-Job-Id")
    status0 = resp.status
    got = 0
    client_err = ""
    try:
        while True:
            chunk = resp.read(1 << 20)
            if not chunk:
                break
            got += len(chunk)
    except Exception as exc:  # noqa: BLE001
        client_err = repr(exc)
    try:
        conn.close()
    except Exception:
        pass
    print(f"   重发: HTTP {status0} jid={jid2} 实收={got / MIB:.2f} MiB "
          f"耗时={time.time() - t0:.1f}s 客户端异常={client_err[:140]}")

    j2 = None
    for _ in range(60):
        if not jid2:
            break
        j2 = counters(base, jid2)
        if j2["status"] != "running":
            break
        time.sleep(0.5)
    q_final = quota_get(base)
    return {"status0": status0, "jid": jid2, "got": got,
            "client_err": client_err, "job": j2, "quota": q_final}


def run_kill_local(port: int) -> None:
    print("\n== B. 本机编排：半份下载时 SIGKILL -> 原卷/同账本重启 -> 重发 ==")
    tmpdir = Path(tempfile.mkdtemp(prefix="quota-kill-", dir="/tmp"))
    spill = tmpdir / "spill"
    state = tmpdir / "state"
    spill.mkdir(parents=True)
    state.mkdir(parents=True)
    log1 = open(tmpdir / "server1.log", "wb")
    log2 = open(tmpdir / "server2.log", "wb")

    env = dict(os.environ)
    env.update({
        # IMAGE_ROOT 必须是镜像所在目录本身（DATA 即 recorder.img/recorder.json 目录）
        "IMAGE_ROOT": str(DATA),
        "SPILL_DIR": str(spill),
        "QUOTA_STATE_DIR": str(state),
        "QUOTA_FLUSH_BYTES": str(MIB),
        "PYTHONUNBUFFERED": "1",
    })
    base = f"http://127.0.0.1:{port}"
    cmd = [sys.executable, "-m", "uvicorn", "app.main:app",
           "--host", "127.0.0.1", "--port", str(port), "--no-access-log"]

    proc1 = subprocess.Popen(cmd, cwd=str(ROOT), env=env, stdout=log1, stderr=subprocess.STDOUT)
    try:
        if not _wait_health(base):
            print("服务1启动失败，日志：")
            print((tmpdir / "server1.log").read_text(errors="replace")[-3000:])
            check("B0. 服务1健康", False)
            write_report("kill-local")
            return
        check("B0. 服务1启动并健康", True, str(tmpdir))

        # 场景 A：同进程内先跑并发两档（292 MiB 空账）
        run_concurrent_phase(base, rep_tag="kill-local")

        # 另从空账开始 B 场景
        qr = quota_set(base, CAP_292, reset=True)
        check("B2. B 场景重置为空账（上限仍 292 MiB）",
              qr["charged_bytes"] == 0 and qr["limit_bytes"] == CAP_292)

        obs = _half_download_and_kill(base, proc1, tmpdir)
        C_live = obs["charged_live"]
        R1 = obs["r1_live"]

        # 用同一状态目录 + 原数据卷重启服务
        proc2 = subprocess.Popen(cmd, cwd=str(ROOT), env=env, stdout=log2, stderr=subprocess.STDOUT)
        try:
            if not _wait_health(base):
                print("服务2重启失败，日志：")
                print((tmpdir / "server2.log").read_text(errors="replace")[-3000:])
                check("B3. 服务2重启健康", False)
                write_report("kill-local")
                return
            check("B3. 强停后用原卷+同一账本重启健康", True)

            q_after = quota_get(base)
            C_disk = q_after["charged_bytes"]
            print(f"   重启后账本已扣(磁盘恢复)={C_disk} ({C_disk / MIB:.3f} MiB)")
            check("B4. 累计扣减跨强停持久化（>100 MiB）", C_disk > 100 * MIB,
                  f"{C_disk / MIB:.3f} MiB")
            drift = C_live - C_disk
            check("B4. 强停记账偏差 <= 2 MiB（落盘窗口）",
                  abs(drift) <= 2 * MIB,
                  f"kill前live={C_live / MIB:.3f} MiB 重启后={C_disk / MIB:.3f} MiB "
                  f"drift={drift / MIB:+.3f} MiB")
            check("B4. 强停未造成多扣超过 2 MiB（磁盘值不高于 live+2MiB）",
                  C_disk <= C_live + 2 * MIB, f"C_disk={C_disk} C_live={C_live}")

            # 重发同档请求
            resend = _resend_after_restart(base, obs["jid"])
            j2 = resend["job"]
            check("B5. 重发请求得到 HTTP 200 响应头（额度在第二遍才耗尽）",
                  resend["status0"] == 200, f"status={resend['status0']}")
            client_failed = bool(resend["client_err"]) or resend["got"] < WAV_TOTAL
            check("B5. 已开始的下载被客户端识别为失败（断流/截断）", client_failed,
                  f"got={resend['got'] / MIB:.2f} MiB err={resend['client_err'][:100]}")
            check("B5. 重发作业终态标明限额原因 quota_exceeded",
                  bool(j2) and j2.get("status") == "quota_exceeded"
                  and "额度" in j2.get("detail", ""),
                  f"{j2.get('status') if j2 else None} {j2.get('detail','')[:180] if j2 else ''}")

            q_final = resend["quota"]
            C_final = q_final["charged_bytes"]
            R2 = j2["image_bytes_read"] if j2 else 0
            check("B6. 重启后账本已扣 == 重启起点 + 重发作业实读",
                  C_final == C_disk + R2,
                  f"final={C_final} disk={C_disk} R2={R2}")
            check("B6. 前后累计扣减 <= 292 MiB 上限", C_final <= CAP_292,
                  f"{C_final / MIB:.3f} MiB / 292 MiB "
                  f"remaining={q_final.get('remaining_bytes')}")
            total_actual = R1 + R2
            check("B6. 强停前后累计实读 <= 上限 + 2 MiB 强停容差",
                  total_actual <= CAP_292 + 2 * MIB,
                  f"R1={R1 / MIB:.3f} MiB R2={R2 / MIB:.3f} MiB "
                  f"sum={total_actual / MIB:.3f} MiB cap+2MiB={(CAP_292 + 2 * MIB) / MIB:.3f}")
            check("B6. 强停窗口多扣/少扣偏差量级 <= 2 MiB",
                  abs(C_live - C_disk) <= 2 * MIB, f"drift={drift}")
            print(f"\n   汇总: R1(强停前实读)={R1 / MIB:.3f} MiB, "
                  f"C_disk(重启恢复)={C_disk / MIB:.3f} MiB, "
                  f"R2(重发作业实读)={R2 / MIB:.3f} MiB, "
                  f"C_final={C_final / MIB:.3f} MiB")
            print(f"   临时目录(含服务日志/状态): {tmpdir}")
        finally:
            proc2.terminate()
            try:
                proc2.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc2.kill()
            log2.close()
    finally:
        if proc1.poll() is None:
            proc1.kill()
        log1.close()

    write_report("kill-local")
    print(f"\n总计 {PASS} 通过 / {FAIL} 失败")
    sys.exit(1 if FAIL else 0)


def main() -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_c = sub.add_parser("concurrent")
    p_c.add_argument("--base", default=os.environ.get("BASE", "http://127.0.0.1:8000"))
    p_e = sub.add_parser("exhaust")
    p_e.add_argument("--base", default=os.environ.get("BASE", "http://127.0.0.1:8000"))
    p_k = sub.add_parser("kill-local")
    p_k.add_argument("--port", type=int, default=8011)
    args = ap.parse_args()

    if args.cmd == "concurrent":
        run_concurrent_phase(args.base)
        write_report("concurrent")
        print(f"\n总计 {PASS} 通过 / {FAIL} 失败")
        return 1 if FAIL else 0
    if args.cmd == "exhaust":
        run_exhaust_phase(args.base)
        write_report("exhaust")
        print(f"\n总计 {PASS} 通过 / {FAIL} 失败")
        return 1 if FAIL else 0
    if args.cmd == "kill-local":
        run_kill_local(args.port)
        return 0


if __name__ == "__main__":
    sys.exit(main())
