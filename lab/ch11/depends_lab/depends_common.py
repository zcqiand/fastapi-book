# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
def tenant_guard(tenantId: str = Path(..., description="")) -> uuid.UUID:  # noqa: N803
    # 形参名必须镜像契约 camelCase（tenantId）才能绑到路径模板 {tenantId}。
    # springboot TenantGuard 镜像的 Depends 包装：路径租户 != 令牌租户 → 403，
    # 在进入端点函数体之前由依赖解析阶段完成（失败即短路，语义与 impl 内首行校验等价）。
    return verify_path_tenant(get_context(), tenantId)

@dataclass(frozen=True)
class PageParams:
    # 家族分页约定 0-based 默认 0/20（crud.page_window 同源），值域在依赖内一次定型
    page: int
    page_size: int


def page_params(
    page: int | None = Query(None, alias="page"),
    page_size: int | None = Query(None, alias="pageSize"),
) -> PageParams:
    # 用 lax int 而非 StrictInt：query 串恒是字符串，strict 模式拒收 "0"（app.py
    # _relax_strict_query_ints 收口的同一缺陷），依赖侧直接以 lax 口径声明免改写。
    resolved_page, resolved_page_size = page_window(page, page_size)
    return PageParams(page=resolved_page, page_size=resolved_page_size)


# ……（中略：与上一段之间省略 depends_common.py 其余行）

def db_session() -> Session:
    # 会话仍由组合根中间件按请求建、经 contextvar 供给（机制不变）；
    # 依赖把「ctx = get_context() + session = ctx.session」两行取货样板收拢成一处声明。
    return get_context().session
