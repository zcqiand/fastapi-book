# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
from contextlib import asynccontextmanager
from sqlalchemy import text

events = []


@asynccontextmanager
async def timed_lifespan(app):
    t0 = time.perf_counter()

    def mark(phase: str, name: str, detail: str = "") -> None:
        item = {"phase": phase, "event": name, "ms": round((time.perf_counter() - t0) * 1000, 3)}
        if detail:
            item["detail"] = detail
        events.append(item)

    mark("startup", "lifespan_enter")
    # pool_pre_ping + select 1：首连真实建 TCP 连接（池预热），读数即连通性检查成本
    with app.state.engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    mark("startup", "engine_ping_select1")
    with app.state.session_factory() as session:
        session.execute(text("SELECT 1"))
    mark("startup", "session_factory_ready")
    mark("startup", "app_ready")
    try:
        yield
    finally:
        ts = time.perf_counter()

        def smark(name: str, detail: str = "") -> None:
            item = {"phase": "shutdown", "event": name,
                    "ms": round((time.perf_counter() - ts) * 1000, 3)}
            if detail:
                item["detail"] = detail
            events.append(item)

        smark("shutdown_received")
        app.state.engine.dispose()
        smark("engine_dispose")
        # dispose 后旧池废弃：checked_out 计数为 0 即无连接滞留（释放确认）
        smark("pool_release_confirmed", f"checked_out={app.state.engine.pool.checkedout()}")
        smark("lifespan_exit")


# 基线应用未注册任何生命周期事件（引擎由装配工厂内建），
# 替换 lifespan_context 与链式包裹语义等价
app.router.lifespan_context = timed_lifespan
