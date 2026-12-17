# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
    def fake_guard(session: Session = Depends(db_session)) -> uuid.UUID:
        # 注入会话与组合根 contextvar 会话必须同一实例——db_session 依赖确实供给了中间件会话
        assert session is get_context().session
        return TENANT1  # 与 JWT tenant_id claim 同租户，保证 impl 复检可过

    parity.experimental.app.dependency_overrides[tenant_guard] = fake_guard
    try:
        # 分歧构造：路径给 T2、守卫返回 T1。若端点裸传路径串，impl 复检 path=T2 vs jwt=T1 → 403；
        # 只有按守卫返回值接线才会 200 且返回 T1 成员——本用例钉死「impl 吃守卫返回值」的接线契约，
        # 该分歧场景不依赖覆盖无法构造（真守卫恒按路径校验）。
        resp = parity.experimental.get(f"/api/v1/tenants/{T2}/members", headers=bearer)
        assert resp.status_code == 200, resp.text
        body = resp.json()
        usernames = {item["username"] for item in body["items"]}
        assert usernames == {"alice", "bob"}, usernames  # T1 的两名成员（证明吃的是守卫返回值 T1）
        assert body["total"] == 2
    finally:
        parity.experimental.app.dependency_overrides.clear()
