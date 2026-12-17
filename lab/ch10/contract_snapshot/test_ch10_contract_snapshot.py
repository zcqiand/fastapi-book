# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
def test_missing_bearer_is_401_envelope(client: TestClient) -> None:
    resp = client.get(f"/api/v1/tenants/{T1}/roles")
    assert resp.status_code == 401
    body = resp.json()
    assert set(body) == {"code", "message"}
    assert body["code"] == "INVALID_CREDENTIALS"
    assert body["message"] == "Bearer token required"


# ……（中略：其余错误面行为快照用例省略）


def test_404_same_shape_missing_vs_cross_tenant(client: TestClient) -> None:
    missing = str(uuid.uuid4())
    resp_missing = client.get(
        f"/api/v1/tenants/{T1}/roles/{missing}", headers=_bearer(client)
    )
    resp_cross = client.get(f"/api/v1/tenants/{T1}/roles/{T2_ROLE}", headers=_bearer(client))
    # 逐字段比对：状态码 / 键集 / code / message 模板全同
    assert resp_missing.status_code == resp_cross.status_code == 404
    body_missing = resp_missing.json()
    body_cross = resp_cross.json()
    assert set(body_missing) == set(body_cross) == {"code", "message"}
    assert body_missing["code"] == body_cross["code"] == "NOT_FOUND"
    assert body_missing["message"] == f"role not found in tenant: {missing}"
    assert body_cross["message"] == f"role not found in tenant: {T2_ROLE}"
