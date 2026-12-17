# -*- coding: utf-8 -*-
"""ch33 ws_lab 对照实测客户端：延迟对照 + 连接规模阶梯 + 连接治理三件 + 回执汇总。

用途：启动 ws_lab 实验服务（6330），跑「轮询 vs 推送」延迟对照（各 N 发逐发留痕）、
      并发 ws 连接阶梯（建连成功率/心跳 RTT/广播扇出）、心跳/断线重连/在线状态实录，
      汇总落回执 JSON。
输入：本包 server.py（HTTP+WS 实验端点）。
Output：receipt_path 指定的回执 JSON。
是否确定性：结构确定性；延迟/规模数值为实测采样（同时输入不同时输出）。
复用提示：改 N_EVENTS / LADDER / POLL_INTERVAL_S 常量即可换挡；需
          fastapi+uvicorn[standard]+websockets+httpx 环境。
"""
from __future__ import annotations

import asyncio
import datetime
import json
import math
import platform
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
import websockets

LAB_ROOT = Path(__file__).resolve().parents[1]

PORT = 6330
BASE = f"http://127.0.0.1:{PORT}"
WS_URI = f"ws://127.0.0.1:{PORT}/lab33/ws"

N_EVENTS = 40                 # 每通道实测发数（卡面要求 >=30）
POLL_INTERVAL_S = 0.2         # 轮询通道节奏 T
HEARTBEAT_INTERVAL_S = 2.0    # 客户端心跳节奏（实验参数实录）
HEARTBEAT_TIMEOUT_S = 5.0     # 心跳超时判定（实验参数实录）
SERVER_WS_PING_INTERVAL_S = 20.0   # uvicorn 服务端保活 ping（实验参数实录）
SERVER_WS_PING_TIMEOUT_S = 20.0    # uvicorn 服务端保活判定（实验参数实录）
LADDER = (50, 100, 200)       # 连接规模阶梯


def now_ms() -> float:
    return time.time() * 1000.0


def _pct(sorted_vals: List[float], q: float) -> Optional[float]:
    if not sorted_vals:
        return None
    idx = max(0, min(len(sorted_vals) - 1, math.ceil(q * len(sorted_vals)) - 1))
    return sorted_vals[idx]


def stats(samples: List[float]) -> Dict[str, Any]:
    s = sorted(samples)
    n = len(s)
    if n == 0:
        return {"n": 0}
    return {
        "n": n,
        "median_ms": round(statistics.median(s), 2),
        "p95_ms": round(_pct(s, 0.95), 2),
        "min_ms": round(s[0], 2),
        "max_ms": round(s[-1], 2),
        "mean_ms": round(statistics.fmean(s), 2),
        "stdev_ms": round(statistics.pstdev(s), 2) if n > 1 else 0.0,
    }


# ---------------------------------------------------------------- 服务进程管理

async def start_server() -> subprocess.Popen:
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", "ws_lab.server:app",
            "--host", "127.0.0.1", "--port", str(PORT),
            "--log-level", "warning",
            "--ws-ping-interval", str(SERVER_WS_PING_INTERVAL_S),
            "--ws-ping-timeout", str(SERVER_WS_PING_TIMEOUT_S),
        ],
        cwd=str(LAB_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    async with httpx.AsyncClient(timeout=2.0) as hc:
        for _ in range(75):
            if proc.poll() is not None:
                raise RuntimeError("ws_lab server exited during startup")
            try:
                r = await hc.get(f"{BASE}/lab33/health")
                if r.status_code == 200 and r.json().get("ok"):
                    return proc
            except Exception:
                pass
            await asyncio.sleep(0.2)
    proc.terminate()
    raise RuntimeError("ws_lab server not healthy in 15s")


# ---------------------------------------------------------------- 延迟对照

async def poll_phase(n: int) -> Dict[str, Any]:
    """轮询通道：持续轮询器按 T 秒周期 GET 状态端点；事件随机相位落入周期。

    忠实建模：轮询器独立于事件触发运行，感知延迟均匀分布于 [0, T+开销]，
    避免触发后首查必中的偏置读数。
    """
    samples: List[float] = []
    detail: List[Dict[str, Any]] = []
    async with httpx.AsyncClient(base_url=BASE, timeout=5.0) as hc:
        base_seq = (await hc.get("/lab33/status")).json()["seq"]
        seen = {"seq": base_seq, "at_ms": None}
        stop = asyncio.Event()

        async def poller():
            while not stop.is_set():
                pj = (await hc.get("/lab33/status")).json()
                seen["at_ms"] = now_ms()      # 先记读到时刻，再放行 seq
                seen["seq"] = pj["seq"]
                await asyncio.sleep(POLL_INTERVAL_S)

        task = asyncio.create_task(poller())
        try:
            for _ in range(n):
                # 随机相位解耦：事件触发时刻均匀散布，避免恒落周期尾的关联偏置
                await asyncio.sleep(random.uniform(0.0, 2.0 * POLL_INTERVAL_S))
                ev = (await hc.post("/lab33/event")).json()
                seq, emit = ev["seq"], ev["emitted_at_ms"]
                t0 = now_ms()
                while seen["seq"] < seq:
                    if now_ms() - t0 > 10000:
                        break  # 超时哨兵
                    await asyncio.sleep(0.005)
                lat = (seen["at_ms"] or now_ms()) - emit
                samples.append(lat)
                detail.append({"seq": seq, "emitted_at_ms": emit,
                               "perceived_ms": round(lat, 2)})
        finally:
            stop.set()
            task.cancel()
    return {"stats": stats(samples), "samples": detail,
            "poll_interval_s": POLL_INTERVAL_S,
            "note": "感知延迟=服务端 emit 时刻到持续轮询器（周期 T=0.2s）首次 GET 读到"
                    "新 seq（本机同钟）；事件随机相位落入轮询周期，延迟含等待下一轮的固有项"}


async def push_phase(n: int) -> Dict[str, Any]:
    """推送通道：触发事件后等 ws 帧（status_changed）到达。"""
    samples: List[float] = []
    detail: List[Dict[str, Any]] = []
    async with websockets.connect(WS_URI, open_timeout=10) as ws:
        hello = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
        async with httpx.AsyncClient(base_url=BASE, timeout=5.0) as hc:
            for _ in range(n):
                ev = (await hc.post("/lab33/event")).json()
                seq, emit = ev["seq"], ev["emitted_at_ms"]
                while True:
                    frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
                    if frame.get("type") == "status_changed" and frame["seq"] >= seq:
                        lat = now_ms() - emit
                        break
                samples.append(lat)
                detail.append({"seq": seq, "emitted_at_ms": emit,
                               "perceived_ms": round(lat, 2)})
    return {"stats": stats(samples), "samples": detail,
            "note": "感知延迟=服务端 emit 时刻到 ws 帧到达客户端（本机同钟）"}


# ---------------------------------------------------------------- 连接规模阶梯

async def scale_phase() -> List[Dict[str, Any]]:
    conns: List[Any] = []
    results: List[Dict[str, Any]] = []
    async with httpx.AsyncClient(base_url=BASE, timeout=5.0) as hc:
        for target in LADDER:
            to_open = target - len(conns)
            open_ok, open_err = 0, 0
            open_ms: List[float] = []

            async def open_one():
                t0 = now_ms()
                ws = await websockets.connect(WS_URI, open_timeout=15)
                await asyncio.wait_for(ws.recv(), timeout=15)  # connected hello
                return ws, now_ms() - t0

            opened = await asyncio.gather(
                *(open_one() for _ in range(to_open)), return_exceptions=True)
            for r in opened:
                if isinstance(r, Exception):
                    open_err += 1
                else:
                    conns.append(r[0])
                    open_ok += 1
                    open_ms.append(r[1])

            # 心跳一轮：每连接 ping→pong 记 RTT
            async def heartbeat(ws):
                t0 = now_ms()
                await ws.send(json.dumps({"type": "ping", "client_ms": t0}))
                while True:
                    frame = json.loads(
                        await asyncio.wait_for(ws.recv(), timeout=HEARTBEAT_TIMEOUT_S))
                    if frame.get("type") == "pong":
                        return now_ms() - t0

            hb = await asyncio.gather(
                *(heartbeat(ws) for ws in conns), return_exceptions=True)
            hb_rtt = [x for x in hb if not isinstance(x, Exception)]
            hb_err = len(hb) - len(hb_rtt)

            # 广播扇出一发：触发事件，全连接等 status_changed 帧
            async def drain(ws):
                while True:
                    frame = json.loads(
                        await asyncio.wait_for(ws.recv(), timeout=15))
                    if frame.get("type") == "status_changed":
                        return now_ms()

            ev = (await hc.post("/lab33/event")).json()
            emit = ev["emitted_at_ms"]
            drains = await asyncio.gather(
                *(drain(ws) for ws in conns), return_exceptions=True)
            got = [x for x in drains if not isinstance(x, Exception)]
            fanout_ms = (round(max(got) - emit, 2) if got else None)

            results.append({
                "rung_connections": target,
                "open_attempted": to_open,
                "open_success": open_ok,
                "open_failed": open_err,
                "open_success_rate": round(open_ok / max(1, to_open), 4),
                "open_ms": stats(open_ms),
                "heartbeat_rtt_ms": stats(hb_rtt),
                "heartbeat_failed": hb_err,
                "broadcast_fanout_ms_last_frame": fanout_ms,
                "broadcast_received": len(got),
                "broadcast_expected": len(conns),
            })

        for ws in conns:
            try:
                await ws.close()
            except Exception:
                pass
    return results


# ---------------------------------------------------------------- 连接治理三件

async def governance(hc: httpx.AsyncClient) -> Dict[str, Any]:
    # 1) 心跳：单连接参数实录 + 连续 10 发 RTT
    async with websockets.connect(WS_URI, open_timeout=10) as ws:
        await asyncio.wait_for(ws.recv(), timeout=5)
        rtts: List[float] = []
        for _ in range(10):
            t0 = now_ms()
            await ws.send(json.dumps({"type": "ping", "client_ms": t0}))
            while True:
                frame = json.loads(
                    await asyncio.wait_for(ws.recv(), timeout=HEARTBEAT_TIMEOUT_S))
                if frame.get("type") == "pong":
                    rtts.append(now_ms() - t0)
                    break
    heartbeat_rec = {
        "client_ping_interval_s": HEARTBEAT_INTERVAL_S,
        "client_timeout_judgement_s": HEARTBEAT_TIMEOUT_S,
        "server_keepalive_ping_interval_s": SERVER_WS_PING_INTERVAL_S,
        "server_keepalive_timeout_s": SERVER_WS_PING_TIMEOUT_S,
        "app_level_ping_pong_rtt_ms": stats(rtts),
    }

    # 2) 断线重连：硬杀一发→在线表清→重连成功
    steps: List[Dict[str, Any]] = []
    ws1 = await websockets.connect(WS_URI, open_timeout=10)
    hello = json.loads(await asyncio.wait_for(ws1.recv(), timeout=5))
    snap = (await hc.get("/lab33/connections")).json()
    steps.append({"step": "connect", "client_id": hello["client_id"],
                  "online_after": snap})
    transport = getattr(ws1, "transport", None)
    if transport is not None:
        transport.abort()
        kill_method = "transport.abort()（TCP 硬断，无 close 帧）"
    else:
        await ws1.close()
        kill_method = "graceful close（回退；transport 不可及）"
    t0 = now_ms()
    reap_ms = None
    while now_ms() - t0 < 8000:
        snap = (await hc.get("/lab33/connections")).json()
        if snap["count"] == 0:
            reap_ms = round(now_ms() - t0, 2)
            break
        await asyncio.sleep(0.05)
    steps.append({"step": "kill", "method": kill_method,
                  "server_table_reap_ms": reap_ms, "online_after": snap})
    ws2 = await websockets.connect(WS_URI, open_timeout=10)
    hello2 = json.loads(await asyncio.wait_for(ws2.recv(), timeout=5))
    snap2 = (await hc.get("/lab33/connections")).json()
    steps.append({"step": "reconnect", "client_id": hello2["client_id"],
                  "online_after": snap2})
    await ws2.close()
    reconnect_ok = reap_ms is not None and snap2.get("count") == 1
    reconnect_rec = {
        "ok": reconnect_ok,
        "steps": steps,
        "note": "杀连接=TCP abort（无 close 帧）；在线表收敛计时=服务端 finally 清表",
    }

    # 3) 在线状态：连接表快照（空表 + 单连接两张）
    await asyncio.sleep(0.3)
    empty_snap = (await hc.get("/lab33/connections")).json()
    ws3 = await websockets.connect(WS_URI, open_timeout=10)
    hello3 = json.loads(await asyncio.wait_for(ws3.recv(), timeout=5))
    single_snap = (await hc.get("/lab33/connections")).json()
    await ws3.close()
    online_rec = {
        "ok": empty_snap["count"] == 0 and single_snap["count"] == 1,
        "snapshots": {"empty": empty_snap, "single_connection": single_snap},
        "note": "服务端连接表 {count, client_ids} 快照；语义立名权在写手臂",
    }

    return {"heartbeat": heartbeat_rec,
            "reconnect": reconnect_rec,
            "online_status": online_rec}


# ---------------------------------------------------------------- 回执汇总

def package_versions() -> Dict[str, str]:
    import fastapi
    import uvicorn
    return {
        "python": platform.python_version(),
        "fastapi": fastapi.__version__,
        "uvicorn": uvicorn.__version__,
        "websockets": websockets.__version__,
        "httpx": httpx.__version__,
    }


async def run_all(receipt_path: Path) -> Dict[str, Any]:
    server = await start_server()
    failures: List[str] = []
    try:
        async with httpx.AsyncClient(base_url=BASE, timeout=10.0) as hc:
            poll = await poll_phase(N_EVENTS)
            push = await push_phase(N_EVENTS)
            ladder = await scale_phase()
            gov = await governance(hc)
    finally:
        server.terminate()
        try:
            server.wait(timeout=10)
        except Exception:
            server.kill()

    if poll["stats"].get("n", 0) < 30 or any(
            d["perceived_ms"] > 10000 for d in poll["samples"]):
        failures.append("poll_phase: 发数不足或含超时样本")
    if push["stats"].get("n", 0) < 30:
        failures.append("push_phase: 发数不足")
    top = ladder[-1] if ladder else {}
    if top.get("open_success_rate", 0) < 1.0:
        failures.append(f"scale_phase: 顶档建连成功率 {top.get('open_success_rate')}")
    if not gov["reconnect"]["ok"]:
        failures.append("governance: 断线重连未闭环")
    if not gov["online_status"]["ok"]:
        failures.append("governance: 在线状态快照不闭环")

    overall = "ok" if not failures else "fail"

    receipt: Dict[str, Any] = {
        "receipt": "ch33-ws-bench",
        "generated_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "environment": {
            "checkout": "_work/checkouts/_e2e/lab（robocopy 副本）",
            "tag": "lab v0.1.6-20261210",
            "commit": "03aad82",
            "port": PORT,
            "venv": str(LAB_ROOT / ".venv"),
            "package_versions": package_versions(),
            "deviation": (
                "实验环境以 _e2e 副本扩展实装承载对照实验：ws_lab/ 为副本新增实验包"
                "（最小 ws 广播端点+轮询对照端点+连接表），非冻结 tag 内容；"
                "冻结 tag 业务码零 WebSocket 实装（仅 pyproject 依赖面"
                " uvicorn[standard]>=0.30），本实测为 ch33 演进里程碑章的通道对照取证。"
                "副本既有文件零改动（仅新增 untracked 实验文件）。"
            ),
        },
        "poll_vs_push": {
            "polling": poll,
            "push": push,
            "headline": {
                "poll_median_ms": poll["stats"]["median_ms"],
                "poll_p95_ms": poll["stats"]["p95_ms"],
                "push_median_ms": push["stats"]["median_ms"],
                "push_p95_ms": push["stats"]["p95_ms"],
                "poll_interval_s": POLL_INTERVAL_S,
            },
            "note": "同一「审核状态变更」事件模型两通道对照；感知延迟口径见各通道 note",
        },
        "connection_scale": {
            "ladder": LADDER,
            "results": ladder,
            "note": "并发 ws 连接阶梯；每连接心跳一轮+广播扇出一发；顶档=资源上限即止",
        },
        "connection_governance": gov,
        "result": {"overall": overall, "failures": failures},
        "raw": {
            "poll_samples_ms": [d["perceived_ms"] for d in poll["samples"]],
            "push_samples_ms": [d["perceived_ms"] for d in push["samples"]],
            "params": {
                "n_events_per_channel": N_EVENTS,
                "poll_interval_s": POLL_INTERVAL_S,
                "heartbeat_interval_s": HEARTBEAT_INTERVAL_S,
                "heartbeat_timeout_s": HEARTBEAT_TIMEOUT_S,
            },
        },
    }

    receipt_path.write_text(
        json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
    return receipt


def main(receipt_path: Path) -> Dict[str, Any]:
    receipt = asyncio.run(run_all(receipt_path))
    hv = receipt["poll_vs_push"]["headline"]
    print(f"overall={receipt['result']['overall']}")
    print(f"poll: median={hv['poll_median_ms']}ms p95={hv['poll_p95_ms']}ms "
          f"(T={POLL_INTERVAL_S}s, n={receipt['poll_vs_push']['polling']['stats']['n']})")
    print(f"push: median={hv['push_median_ms']}ms p95={hv['push_p95_ms']}ms "
          f"(n={receipt['poll_vs_push']['push']['stats']['n']})")
    for r in receipt["connection_scale"]["results"]:
        print(f"scale {r['rung_connections']}: open_ok={r['open_success']}/{r['open_attempted']} "
              f"hb_rtt_median={r['heartbeat_rtt_ms'].get('median_ms')}ms "
              f"fanout_last={r['broadcast_fanout_ms_last_frame']}ms "
              f"recv={r['broadcast_received']}/{r['broadcast_expected']}")
    gov = receipt["connection_governance"]
    print(f"governance: reconnect_ok={gov['reconnect']['ok']} "
          f"online_ok={gov['online_status']['ok']} heartbeat_rtt_median="
          f"{gov['heartbeat']['app_level_ping_pong_rtt_ms'].get('median_ms')}ms")
    print(f"receipt={receipt_path}")
    return receipt
