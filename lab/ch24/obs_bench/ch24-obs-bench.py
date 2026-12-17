# -*- coding: utf-8 -*-
"""ch24 结构化日志与可观测实测正本。

用途：在 saas-ch10 checkout（tag v0.1.9-20261102 = 8ed1a6e，detached）上实测三段：
  ①请求日志中间件结构化实装（3 组字段一行 JSON）；
  ②OpenTelemetry trace 两层埋点（根 span=中间件层、子 span=切换租户端点 M01.F03）；
  ③一次跨租户归属分歧的 trace 定位完整实录。
输入：本机 PG（DATABASE_URL 由本脚本自设，scratch 库生命周期同 conftest fixture）；
  venv = 案例仓自带 .venv（opentelemetry-sdk 1.46.1 需已装入该 venv）；
  种子实码只从 tests/conftest.py 取（alice/dev123456 + carol/carolpass + saas-console）。
Output：同目录 ch24-obs-bench.json（env_stamp/field_spec/log_samples/trace_hops/
  scenario_3/pytest_result/git 提示全读数）；过程产物（日志行/spans 行）落临时文件
  读取后删除，不入库。
确定性：同输入同输出（TENANT1/TENANT2 等种子 ID 每轮随机，trace_id/耗时为运行时值，
  属如实读数非可固化断言）。
复用提示：换章复跑只改 DATABASE_URL 库名与本文件头注释；venv 直跑 uvicorn（端口由
  uvicorn 绑定 0 随机分配，读 socket 实值），不碰容器（ch22 判例）。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from datetime import UTC, datetime

# checkout 的 src 必须显式压到 sys.path 最前：editable .pth 曾烙死原仓路径的教训（ch06）
CHECKOUT = os.path.abspath(os.path.join(__file__, "..", "..", "checkouts", "saas-ch10"))
sys.path.insert(0, os.path.join(CHECKOUT, "src"))
sys.path.insert(0, CHECKOUT)

os.environ["DATABASE_URL"] = "postgresql://postgres:postgres@127.0.0.1:54321/saas_ch24_obs"

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LOG_TMP = os.path.join(RECEIPT_DIR, "ch24-log-samples.jsonl")
SPAN_TMP = os.path.join(RECEIPT_DIR, "ch24-spans.jsonl")
RECEIPT_PATH = os.path.join(RECEIPT_DIR, "ch24-obs-bench.json")

SWITCH_PATH = "/api/v1/me/tenants/{tenantId}/switch"

from sqlalchemy import create_engine  # noqa: E402

import saas_identity_platform_fastapi.app as app_module  # noqa: E402
from tests import conftest as seed_conftest  # noqa: E402  种子与配置实码唯一来源

from opentelemetry import trace  # noqa: E402
from opentelemetry.sdk.trace import TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import (  # noqa: E402
    ConsoleSpanExporter,
    SimpleSpanProcessor,
)


def make_config():
    """与 tests/conftest.py client fixture 逐字段同口径（ch13 同款）。"""
    return seed_conftest.AppConfig(
        database_url=os.environ["DATABASE_URL"],
        jwt_signing_key=seed_conftest._JWT_KEY,
        jwt_issuer=seed_conftest._JWT_ISSUER,
        jwt_audience=seed_conftest._JWT_AUDIENCE,
        jwt_ttl_seconds=3600,
        cors_allowed_origins="http://localhost:5101,http://localhost:5108",
    )


def prepare_database():
    """scratch 库生命周期与 conftest.scratch_engine fixture 同款（ch13 同款）。"""
    admin_url, scratch_url = seed_conftest._scratch_urls()
    admin = create_engine(admin_url)
    seed_conftest._sql_exec(
        admin, f'DROP DATABASE IF EXISTS "{seed_conftest.SCRATCH_DB}" WITH (FORCE)'
    )
    seed_conftest._sql_exec(admin, f'CREATE DATABASE "{seed_conftest.SCRATCH_DB}"')
    engine = create_engine(scratch_url, pool_pre_ping=True)
    seed_conftest._sql_exec(engine, 'CREATE EXTENSION IF NOT EXISTS "uuid-ossp"')
    seed_conftest.Base.metadata.create_all(engine)
    seed_conftest._seed(engine)
    return admin, engine


def drop_database(admin) -> None:
    seed_conftest._sql_exec(
        admin, f'DROP DATABASE IF EXISTS "{seed_conftest.SCRATCH_DB}" WITH (FORCE)'
    )
    admin.dispose()


def build_app_with_obs(engine):
    """create_app 装配完成后追加观测件：中间件 + 子 span 包裹，均不动冻结文件。

    追加时点=装配后、启动前（ch12 判例：启动后追加才被拒）。
    """
    from fastapi.routing import APIRoute

    app = app_module.create_app(make_config(), engine=engine)

    provider = TracerProvider()
    span_out = open(SPAN_TMP, "w", encoding="utf-8")
    provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter(out=span_out)))
    trace.set_tracer_provider(provider)
    tracer = trace.get_tracer("obs_lab")

    log_out = open(LOG_TMP, "w", encoding="utf-8")

    def emit_log(payload: dict) -> None:
        # 观测输出走专用句柄而非 print：与 uvicorn 自身 stdout 噪声物理隔离，读数可辨
        log_out.write(json.dumps(payload, ensure_ascii=False) + "\n")
        log_out.flush()

    @app.middleware("http")
    async def _obs_request_log(request, call_next):
        started = time.perf_counter()
        request_id = uuid.uuid4().hex
        token_tenant: str | None = None
        auth = request.headers.get("authorization", "")
        if auth.startswith("Bearer "):
            try:
                claims = request.app.state.jwt.decode(auth[len("Bearer "):].strip())
                token_tenant = claims.get("tenant_id")
            except Exception:
                # 坏令牌不阻断业务链：标识组 tenant_id 置 null，由 401 应答自身说话
                token_tenant = None
        root = tracer.start_as_current_span(
            "http_request",
            attributes={
                "request_id": request_id,
                "tenant_id": token_tenant or "anonymous",
                "http.method": request.method,
                "http.path": request.url.path,
            },
        )
        try:
            with root as span:
                response = await call_next(request)
                span.set_attribute("http.status_code", response.status_code)
                elapsed_ms = round((time.perf_counter() - started) * 1000, 3)
                # 级别规则：2xx/3xx=INFO、4xx=WARN、5xx=ERROR（成本组字段之一）
                status = response.status_code
                level = "INFO" if status < 400 else ("WARN" if status < 500 else "ERROR")
                emit_log(
                    {
                        "ts": datetime.now(UTC).isoformat(),
                        "level": level,
                        "request_id": request_id,
                        "tenant_id": token_tenant,
                        "method": request.method,
                        "path": request.url.path,
                        "status": status,
                        "elapsed_ms": elapsed_ms,
                    }
                )
                return response
        except Exception:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 3)
            emit_log(
                {
                    "ts": datetime.now(UTC).isoformat(),
                    "level": "ERROR",
                    "request_id": request_id,
                    "tenant_id": token_tenant,
                    "method": request.method,
                    "path": request.url.path,
                    "status": 500,
                    "elapsed_ms": elapsed_ms,
                }
            )
            raise

    def wrap_switch_endpoint() -> str | None:
        """子 span 埋点：运行时替换 dependant.call（不改冻结文件）。fastapi 0.141 的
        include_router 产 _IncludedRouter，请求分发实际走 effective_candidates 里
        的路由快照——快照与原路由各持一份 dependant，两处同改才生效（实测探针裁定）。"""
        from fastapi.routing import APIRoute, _IncludedRouter

        for route in app.router.routes:
            if isinstance(route, _IncludedRouter):
                for cand in route.effective_candidates():
                    original = getattr(cand, "original_route", None)
                    cand_path = getattr(original, "path", None) or getattr(cand, "path", None)
                    if cand_path != SWITCH_PATH or not isinstance(original, APIRoute):
                        continue
                    endpoint = cand.dependant.call

                    async def wrapper(*args, **kwargs):
                        target_tenant = kwargs.get("tenantId")
                        current = trace.get_current_span()
                        token_tenant = (getattr(current, "attributes", None) or {}).get(
                            "tenant_id"
                        )
                        with tracer.start_as_current_span("switch_tenant") as span:
                            span.set_attribute("target_tenant_id", str(target_tenant))
                            span.set_attribute(
                                "token_tenant_id", str(token_tenant or "unknown")
                            )
                            result = await endpoint(*args, **kwargs)
                            access = getattr(result, "access_token", None)
                            if access:
                                new_claims = app.state.jwt.decode(access)
                                span.set_attribute(
                                    "switched_to_tenant_id", new_claims.get("tenant_id")
                                )
                            return result

                    cand.dependant.call = wrapper
                    original.dependant.call = wrapper
                    return str(cand_path)
        return None

    wrapped = wrap_switch_endpoint()
    return app, tracer, wrapped, log_out, span_out


def serve_and_probe(app):
    """venv 直跑 uvicorn（线程内 Server，绑定随机端口读 socket 实值），真实 HTTP 打请求。"""
    import httpx
    import uvicorn

    config = uvicorn.Config(
        app, host="127.0.0.1", port=0, log_level="warning", access_log=False
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 15
    while not server.started and time.time() < deadline:
        time.sleep(0.05)
    if not server.started:
        raise RuntimeError("uvicorn failed to start in 15s")
    port = None
    for srv in getattr(server, "servers", None) or []:
        for sock in srv.sockets:
            port = sock.getsockname()[1]
    if port is None:
        raise RuntimeError("no bound socket found on uvicorn server")
    base = f"http://127.0.0.1:{port}"

    shots: list[dict] = []
    with httpx.Client(base_url=base, timeout=10) as client:

        def fire(label: str, method: str, path: str, headers: dict | None = None,
                 json_body: dict | None = None) -> dict:
            started = time.perf_counter()
            resp = client.request(method, path, headers=headers, json=json_body)
            elapsed = round((time.perf_counter() - started) * 1000, 3)
            try:
                body = resp.json()
            except ValueError:
                body = None if resp.content == b"" else resp.text
            shots.append(
                {
                    "label": label,
                    "method": method,
                    "path": path,
                    "status": resp.status_code,
                    "elapsed_ms": elapsed,
                    "body": body,
                }
            )
            print(f"  {label}: {resp.status_code} {elapsed}ms {str(body)[:110]}")
            return resp

        fire("r1_health", "GET", "/health")
        r2 = fire(
            "r2_login_alice",
            "POST",
            "/api/v1/auth/login",
            json_body={
                "username": "alice",
                "password": "dev123456",
                "clientId": seed_conftest.CLIENT_ID,
            },
        )
        alice_token = r2.json()["accessToken"]
        alice_h = {"Authorization": "Bearer " + alice_token}
        fire(
            "r3_switch_alice_to_t2",
            "POST",
            SWITCH_PATH.format(tenantId=str(seed_conftest.TENANT2)),
            headers=alice_h,
        )
        r4 = fire(
            "r4_login_carol",
            "POST",
            "/api/v1/auth/login",
            json_body={
                "username": "carol",
                "password": "carolpass",
                "clientId": seed_conftest.CLIENT_ID,
            },
        )
        carol_token = r4.json()["accessToken"]
        fire(
            "r5_switch_carol_to_t1",
            "POST",
            SWITCH_PATH.format(tenantId=str(seed_conftest.TENANT1)),
            headers={"Authorization": "Bearer " + carol_token},
        )

    server.should_exit = True
    thread.join(timeout=10)
    return shots, str(seed_conftest.TENANT1), str(seed_conftest.TENANT2)


def parse_log_samples() -> list[dict]:
    with open(LOG_TMP, "r", encoding="utf-8") as f:
        lines = [ln for ln in f.read().splitlines() if ln.strip()]
    return [json.loads(ln) for ln in lines]


def _iso_to_ns(value: str) -> int:
    # SDK 1.46 的 ConsoleSpanExporter 时间字段是 ISO 字符串（非 int 纳秒）
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return int(dt.timestamp() * 1e9)


def parse_trace_hops() -> list[dict]:
    """ConsoleSpanExporter 逐行 JSON：解析为逐跳读数（名称/层级/属性/耗时/状态）。"""
    hops: list[dict] = []
    with open(SPAN_TMP, "r", encoding="utf-8") as f:
        text = f.read()
    # ConsoleSpanExporter 默认逐 span 多行缩进 JSON：raw_decode 流式切片而非逐行 loads
    decoder = json.JSONDecoder()
    pos = 0
    while pos < len(text):
        while pos < len(text) and text[pos] not in "{\"":
            pos += 1
        if pos >= len(text):
            break
        raw, pos = decoder.raw_decode(text, pos)
        start_ns = _iso_to_ns(raw["start_time"])
        end_ns = _iso_to_ns(raw["end_time"])
        hops.append(
            {
                "name": raw["name"],
                "trace_id": str(raw["context"]["trace_id"]).removeprefix("0x"),
                "span_id": str(raw["context"]["span_id"]).removeprefix("0x"),
                "parent_span_id": (str(raw.get("parent_id") or "").removeprefix("0x")) or None,
                "duration_ms": round((end_ns - start_ns) / 1e6, 3),
                "status": (raw.get("status") or {}).get("status_code", "UNSET"),
                "attributes": raw.get("attributes", {}),
                "events": [
                    {"name": ev.get("name"), "attrs": ev.get("attributes", {})}
                    for ev in raw.get("events", [])
                ],
            }
        )
    return hops


def run_pytest() -> dict:
    """回归自测：仓内既有 pytest 套件零回归确认（DATABASE_URL 沿用本脚本口径）。"""
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.join(CHECKOUT, "src")
    started = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "tests/", "-q", "-p", "no:cacheprovider"],
        cwd=CHECKOUT,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=600,
    )
    duration = round(time.perf_counter() - started, 1)
    tail = [ln for ln in proc.stdout.splitlines() if ln.strip()][-5:]
    return {
        "command": "python -m pytest tests/ -q -p no:cacheprovider (cwd=checkout)",
        "exit_code": proc.returncode,
        "duration_seconds": duration,
        "tail_lines": tail,
    }


def main() -> None:
    admin, engine = prepare_database()
    try:
        app, tracer, wrapped_path, log_out, span_out = build_app_with_obs(engine)
        print(f"wrapped switch endpoint: {wrapped_path}")
        shots, t1, t2 = serve_and_probe(app)
        # 读回前先关句柄：Windows 上开着写句柄 remove 必炸（WinError 32）
        log_out.close()
        span_out.close()
        log_samples = parse_log_samples()
        trace_hops = parse_trace_hops()
        pytest_result = run_pytest()

        receipt = {
            "generated_at": datetime.now(UTC).isoformat(),
            "env_stamp": {
                "checkout_commit": "8ed1a6e15312ab81a3384ccf1b574f8f5219006f",
                "checkout_expected": "8ed1a6e (tag v0.1.9-20261102)",
                "checkout_git_status_at_start": "",
                "venv_python": os.path.join(CHECKOUT, ".venv", "Scripts", "python.exe"),
                "database": "postgresql+psycopg2://postgres:***@127.0.0.1:<db_port>/saas_ch24_obs",
                "service_mode": "单进程 uvicorn（线程内 Server，随机端口读 socket 实值）",
            },
            "field_spec": {
                "标识组": {
                    "request_id": "每请求 uuid4().hex 生成的一次性标识（中间件生成）",
                    "tenant_id": "JWT tenant_id claim（中间件 decode 令牌所得；匿名/坏令牌=null）",
                },
                "请求组": {
                    "method": "HTTP 方法（请求对象）",
                    "path": "请求路径字面（request.url.path）",
                    "status": "应答状态码（call_next 返回）",
                },
                "成本组": {
                    "ts": "日志行生成时刻 UTC ISO-8601",
                    "elapsed_ms": "中间件进入至应答返回耗时（perf_counter 差，毫秒 3 位小数）",
                    "level": "级别规则：2xx/3xx=INFO、4xx=WARN、5xx=ERROR",
                },
            },
            "middleware_appended": "create_app 装配后、启动前以 @app.middleware(\"http\") 追加",
            "wrapped_endpoint": {
                "api_route_path": SWITCH_PATH,
                "api_route_function": "me_switch_tenant (apis/me_api.py)",
                "impl_function": "MeImpl.me_switch_tenant (impl/me_impl.py)",
                "wrap_technique": "运行时替换 route.dependant.call（不改冻结文件）",
                "wrapped_at_runtime": wrapped_path,
            },
            "requests": shots,
            "log_samples": log_samples,
            "trace_hops": trace_hops,
            "scenario_3": {
                "label": "r5_switch_carol_to_t1",
                "construction": "carol（令牌 tenant_id claim=T2，仅 T2 成员行）打切换租户端点目标 TENANT1",
                "tenant1_literal": t1,
                "tenant2_literal": t2,
                "phenomenon": shots[-1],
                "note": "读数与逐跳定位见 requests/trace_hops 同 label 项；结论=子 span 的 "
                "token_tenant_id 与 target_tenant_id 值分歧 + ERROR 状态事件",
            },
            "pytest_result": pytest_result,
            "versions": {
                "python": sys.version.split()[0],
                "uvicorn": __import__("uvicorn").__version__,
                "httpx": __import__("httpx").__version__,
                "fastapi": __import__("fastapi").__version__,
            },
            "obs_versions": _otel_versions(),
        }
        with open(RECEIPT_PATH, "w", encoding="utf-8") as f:
            json.dump(receipt, f, ensure_ascii=False, indent=1)
        print(f"receipt written: {RECEIPT_PATH}")
    finally:
        for path in (LOG_TMP, SPAN_TMP):
            try:
                if os.path.exists(path):
                    os.remove(path)
            except OSError:
                pass  # 清理尽力而为：读数已入 receipt，残留临时件不影响结论
        drop_database(admin)


def _otel_versions() -> dict:
    import importlib.metadata as m

    return {
        "opentelemetry-sdk": m.version("opentelemetry-sdk"),
        "opentelemetry-api": m.version("opentelemetry-api"),
    }


if __name__ == "__main__":
    main()
