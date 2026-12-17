# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
logger = logging.getLogger("saas.request_log")
logger.setLevel(logging.INFO)

# 挂载时机有硬约束：starlette 在应用启动后拒绝再 add_middleware，
# 所以本装饰器必须放在首个请求发出之前
@app.middleware("http")
async def request_log_middleware(request, call_next):
    # perf_counter 是单调时钟，不受系统对时跳变影响；测耗时必须用它而不是 time.time
    started = time.perf_counter()
    response = await call_next(request)
    elapsed_ms = (time.perf_counter() - started) * 1000
    logger.info(
        '%s "%s %s" %d %.3fms',
        request.client.host if request.client else "-",
        request.method,
        request.url.path,
        response.status_code,
        elapsed_ms,
    )
    return response
