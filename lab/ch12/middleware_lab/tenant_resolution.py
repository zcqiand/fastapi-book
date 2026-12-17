# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
# 租户解析中间件：每个请求进门时，从令牌里解出「这个请求属于哪个租户」。
# 为什么放在中间件而不是在路由函数里逐个解析：
#   租户归属是所有租户级接口的共同前缀问题，放在中间件里做一次，
#   后续守卫、路由、业务层都能从 request.state.tenant_id 直接拿到，
#   不必每个接口重复「取标头 → 验签 → 取 claim」三步。

# 挂载时机是硬约束：starlette 只允许在应用收到第一个请求之前挂中间件，
# 启动后再挂会直接报错。所以中间件必须紧跟工厂创建落笔。
@app.middleware("http")
async def tenant_resolution_middleware(request: Request, call_next):
    # 本层只产出标识：把令牌里的 tenant_id 写进 request.state，
    # 拦截决策由既有守卫负责（路径租户与标识不一致时由它拒绝）。
    auth_header = request.headers.get("Authorization")
    if auth_header and auth_header.startswith("Bearer "):
        # 切掉「Bearer 」前缀取纯令牌；切片长度与字面量同源，改前缀不会漏改
        token = auth_header[len("Bearer "):].strip()
        # 验签器由装配工厂装在 app.state 上（密钥/签发方/受众在配置期已定），
        # decode 返回的就是签发时写入的 claim 集合
        claims = request.app.state.jwt.decode(token)
        # 挂到 request.state：这是框架提供的「每请求暂存区」，
        # 同一请求后续任何一层都能读到，且不会泄漏到别的请求
        request.state.tenant_id = claims.get("tenant_id")
    # 无令牌的请求不写标识、原样放行：是否要求令牌由各路由的依赖链决定，
    # 本层不做缺令牌的判定，避免两层各管一半同一件事
    return await call_next(request)
