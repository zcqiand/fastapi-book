# -*- coding: utf-8 -*-
"""ch33 ws_lab 实验服务：最小 WebSocket 广播 + HTTP 轮询对照端点。

用途：ch33「WebSocket 推送 vs HTTP 轮询」对照实测的服务端面。
性质：_e2e 副本新增实验文件（零 Edit checkout 既有文件），非冻结 tag 内容。
端点：
  GET  /lab33/health       健康探针
  POST /lab33/event        触发一次「审核状态变更」事件并广播到全部 ws 客户端
  GET  /lab33/status       当前状态快照（轮询通道读点）
  GET  /lab33/connections  在线状态快照（连接表）
  WS   /lab33/ws           订阅通道：连上即入表广播；收 ping 回 pong
"""
from __future__ import annotations

import asyncio
import json
import time

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI(title="ch33-ws-lab")


class Hub:
    """事件序号 + 广播 + 连接表。"""

    def __init__(self) -> None:
        self.seq = 0
        self.status = "pending"
        self.emitted_at_ms = 0.0
        self.clients: dict[int, WebSocket] = {}
        self._next_id = 1
        self._lock = asyncio.Lock()

    @staticmethod
    def now_ms() -> float:
        return time.time() * 1000.0

    async def emit(self, status: str) -> dict:
        async with self._lock:
            self.seq += 1
            self.status = status
            self.emitted_at_ms = self.now_ms()
            frame = json.dumps(
                {
                    "type": "status_changed",
                    "seq": self.seq,
                    "status": self.status,
                    "emitted_at_ms": self.emitted_at_ms,
                },
                ensure_ascii=False,
            )
            dead = []
            for cid, ws in list(self.clients.items()):
                try:
                    await ws.send_text(frame)
                except Exception:
                    dead.append(cid)
            for cid in dead:
                self.clients.pop(cid, None)
            return {
                "seq": self.seq,
                "status": self.status,
                "emitted_at_ms": self.emitted_at_ms,
                "fanout_targets": len(self.clients),
            }


hub = Hub()


@app.get("/lab33/health")
async def health():
    return {"ok": True}


@app.post("/lab33/event")
async def trigger_event():
    status = "approved" if hub.seq % 2 == 0 else "reviewing"
    return await hub.emit(status)


@app.get("/lab33/status")
async def get_status():
    return {
        "seq": hub.seq,
        "status": hub.status,
        "emitted_at_ms": hub.emitted_at_ms,
        "server_now_ms": hub.now_ms(),
    }


@app.get("/lab33/connections")
async def connections():
    return {"count": len(hub.clients), "client_ids": sorted(hub.clients.keys())}


@app.websocket("/lab33/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    cid = hub._next_id
    hub._next_id += 1
    hub.clients[cid] = ws
    try:
        await ws.send_text(
            json.dumps(
                {
                    "type": "connected",
                    "client_id": cid,
                    "server_now_ms": hub.now_ms(),
                },
                ensure_ascii=False,
            )
        )
        while True:
            raw = await ws.receive_text()
            try:
                req = json.loads(raw)
            except ValueError:
                req = {}
            if req.get("type") == "ping":
                await ws.send_text(
                    json.dumps(
                        {
                            "type": "pong",
                            "client_echo_ms": req.get("client_ms"),
                            "server_now_ms": hub.now_ms(),
                        },
                        ensure_ascii=False,
                    )
                )
            elif req.get("type") == "unsubscribe":
                break
    except WebSocketDisconnect:
        pass
    finally:
        hub.clients.pop(cid, None)
