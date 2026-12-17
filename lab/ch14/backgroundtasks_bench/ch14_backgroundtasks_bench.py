# -*- coding: utf-8 -*-
"""ch14 BackgroundTasks 吞吐对比实测（同步式 vs 后台式）。

用途:
    在 saas-ch10 checkout 内生成最小 FastAPI 实验应用（/bench/invite-sync 与
    /bench/invite-bg 两端点），用 checkout venv 的 uvicorn 起停服务（临时端口 5199），
    顺序 5 轮对比两式「接口应答耗时」与「任务完成时点差」，另做 1 组 10 并发探针。

输入:
    --checkout  checkout 根目录（默认 saas-ch10 路径）
    --python    venv python 路径（默认 checkout 内 .venv/Scripts/python.exe）
    --out       读数 JSON 输出路径（默认同目录 ch14-backgroundtasks-bench-readings.json）

Output:
    读数 JSON：sequential（两式各 5 轮逐轮读数+均值）、concurrency_probe（10 并发
    应答 P95 与任务完成时点分布）、env（版本读数）。

是否确定性:
    否（跨进程网络时序读数，单机同载下量级可复现，绝对值随机器波动）。

复用提示:
    实验桩 SLOW_TASK_SECONDS 写死为 0.8s 固定停顿模拟外呼（申报口径，见
    experiment_stub_declaration）；换端口改 PORT 常量；实验应用文件由本脚本写入
    checkout 根并在收尾删除，不留痕。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

# 实验桩申报口径：固定时长停顿模拟「邀请通知邮件」类外呼耗时操作（非真实 SMTP）。
SLOW_TASK_SECONDS = 0.8
PORT = 5199
ROUNDS = 5
CONCURRENCY = 10

APP_SOURCE = f'''# -*- coding: utf-8 -*-
# ch14 实验应用（本章实验副本，非冻结基线在档）：最小两式对比端点。
# 实验桩：SLOW_TASK_SECONDS 固定停顿模拟外呼，非真实邮件发送。
import asyncio
import time
from fastapi import FastAPI, BackgroundTasks

SLOW_TASK_SECONDS = {SLOW_TASK_SECONDS}

app = FastAPI()
_records: list[dict] = []


async def _invite_notify(record: dict) -> None:
    # 慢任务本体：与同步式共用同一停顿时长，保证两式口径可比
    await _slow_external_call()
    record["task_done_at"] = time.perf_counter()


async def _slow_external_call() -> None:
    # 为什么用 asyncio.sleep 而非 time.sleep：基线端点为 async def，
    # 线程阻塞会把整个事件循环卡死，测不出「应答与任务解耦」的真实差异
    await asyncio.sleep(SLOW_TASK_SECONDS)


@app.post("/bench/invite-sync")
async def invite_sync():
    record = {{"mode": "sync", "task_started_at": time.perf_counter()}}
    _records.append(record)
    # 同步式：慢任务在应答前原地完成，任务完成时点必然早于应答时点
    await _slow_external_call()
    record["respond_at"] = time.perf_counter()
    record["task_done_at"] = record["respond_at"]
    return {{"mode": "sync"}}


@app.post("/bench/invite-bg")
async def invite_bg(bg: BackgroundTasks):
    record = {{"mode": "bg", "task_registered_at": time.perf_counter()}}
    _records.append(record)
    bg.add_task(_invite_notify, record)
    record["respond_at"] = time.perf_counter()
    return {{"mode": "bg"}}


@app.get("/bench/timeline")
async def timeline():
    # 读数统一走服务进程 perf_counter 单一时钟域，避免跨进程时钟对齐误差；
    # 未完成任务 task_lag_ms=None（后台式应答早于任务完成，客户端需轮询等落点）
    out = []
    for r in _records:
        item = dict(r)
        item["task_lag_ms"] = (round((r["task_done_at"] - r["respond_at"]) * 1000, 2)
                               if "task_done_at" in r else None)
        out.append(item)
    return out


@app.post("/bench/reset")
async def reset():
    _records.clear()
    return {{"ok": True}}
'''

APP_FILENAME = "_ch14_bench_app.py"


def post(url: str) -> tuple[float, bytes]:
    t0 = time.perf_counter()
    with urllib.request.urlopen(urllib.request.Request(url, method="POST", data=b"{}",
                                                       headers={"Content-Type": "application/json"})) as resp:
        body = resp.read()
    return (time.perf_counter() - t0) * 1000, body


def get_json(url: str):
    with urllib.request.urlopen(url) as resp:
        return json.loads(resp.read())


def wait_ready(base: str, proc: subprocess.Popen, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"uvicorn 提前退出 code={proc.returncode}")
        try:
            get_json(base + "/bench/timeline")
            return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError("uvicorn 启动超时")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--checkout", default=r"D:\qiand-life\1-projects\xr-knowledge-suite\output\xr-know-026\_work\checkouts\saas-ch10")
    ap.add_argument("--python", default=None)
    ap.add_argument("--out", default=str(Path(__file__).with_name("ch14-backgroundtasks-bench-readings.json")))
    args = ap.parse_args()

    checkout = Path(args.checkout)
    py = Path(args.python) if args.python else checkout / ".venv" / "Scripts" / "python.exe"
    app_path = checkout / APP_FILENAME
    app_path.write_text(APP_SOURCE, encoding="utf-8")  # 实验改动只落 checkout 新增文件

    env = {k: v for k, v in os.environ.items() if k.lower() not in
           ("http_proxy", "https_proxy", "all_proxy")}
    proc = subprocess.Popen(
        [str(py), "-m", "uvicorn", f"{APP_FILENAME[:-3]}:app", "--port", str(PORT), "--log-level", "warning"],
        cwd=str(checkout), env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    base = f"http://127.0.0.1:{PORT}"
    readings: dict = {}
    try:
        wait_ready(base, proc)
        sequential = {}
        for mode in ("sync", "bg"):
            post(base + "/bench/reset")
            rows = []
            for i in range(ROUNDS):
                latency_ms, _ = post(f"{base}/bench/{'invite-' + mode}")
                # 后台式应答早于任务完成，轮询到本轮记录的 task_lag_ms 落定再取数
                deadline = time.time() + SLOW_TASK_SECONDS + 2.0
                rec = None
                while time.time() < deadline:
                    tl = get_json(base + "/bench/timeline")
                    cand = tl[-1] if tl else None
                    if cand is not None and cand.get("task_lag_ms") is not None:
                        rec = cand
                        break
                    time.sleep(0.05)
                if rec is None:
                    raise RuntimeError(f"round {mode}#{i + 1} 任务时点未落定")
                rows.append({
                    "round": i + 1,
                    "respond_ms_client": round(latency_ms, 2),
                    "task_lag_ms": rec["task_lag_ms"],  # 任务完成时点 - 应答时点（服务端单一时钟域）
                })
                time.sleep(0.1)
            sequential[mode] = {
                "rows": rows,
                "respond_ms_avg": round(statistics.fmean(r["respond_ms_client"] for r in rows), 2),
                "task_lag_ms_avg": round(statistics.fmean(r["task_lag_ms"] for r in rows), 2),
            }
        readings["sequential"] = sequential

        # 表外佐证：10 并发打后台式端点，观察应答 P95 与任务完成时点分布
        post(base + "/bench/reset")
        import concurrent.futures
        import httpx  # 连接池化，规避 Windows 本地高频建连被掐断（10053）
        t_all0 = time.perf_counter()
        probe_latencies: list[float] = []
        with httpx.Client(base_url=base, timeout=30.0) as client:
            def _one(_: int) -> None:
                t0 = time.perf_counter()
                for attempt in range(3):
                    try:
                        client.post("/bench/invite-bg", json={})
                        break
                    except Exception:
                        if attempt == 2:
                            raise
                        time.sleep(0.2)
                probe_latencies.append((time.perf_counter() - t0) * 1000)
            with concurrent.futures.ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
                list(pool.map(_one, range(CONCURRENCY)))
        latencies = probe_latencies
        wall_total_ms = (time.perf_counter() - t_all0) * 1000
        time.sleep(SLOW_TASK_SECONDS + 1.0)  # 等全部后台任务落时间戳
        tl = get_json(base + "/bench/timeline")
        lags = sorted(r["task_lag_ms"] for r in tl if r["mode"] == "bg")
        lat_sorted = sorted(latencies)
        p95_idx = min(len(lat_sorted) - 1, int(round(0.95 * (len(lat_sorted) - 1))))
        readings["concurrency_probe"] = {
            "note": "表外佐证",
            "n": CONCURRENCY,
            "respond_ms_all": [round(x, 2) for x in latencies],
            "respond_p95_ms": round(lat_sorted[p95_idx], 2),
            "respond_max_ms": round(lat_sorted[-1], 2),
            "wall_total_ms": round(wall_total_ms, 2),
            "task_lag_ms_min": round(lags[0], 2),
            "task_lag_ms_max": round(lags[-1], 2),
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        app_path.unlink(missing_ok=True)  # 收尾还原：实验应用文件删除，checkout 回干净态

    Path(args.out).write_text(json.dumps(readings, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(readings, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
