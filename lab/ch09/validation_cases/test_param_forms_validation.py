# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
from __future__ import annotations

from fastapi.testclient import TestClient


def _auth(client: TestClient, token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _create_brand(client: TestClient, token: str, code: str) -> None:
    resp = client.post(
        "/api/catalog/brands",
        json={"code": code, "name": f"牌号{code}", "inspectionObjectCode": "OBJ-01"},
        headers=_auth(client, token),
    )
    assert resp.status_code == 200, resp.text


def test_query_form_legal_list_echoes_params(db_client: TestClient, bearer: str) -> None:
    _create_brand(db_client, bearer, "BR-90")
    resp = db_client.get(
        "/api/catalog/brands?page=1&pageSize=5&keyword=BR-90",
        headers=_auth(db_client, bearer),
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["page"] == 1  # 查询参数合法时逐键回显
    assert body["pageSize"] == 5
    assert body["total"] == 1
    assert body["items"][0]["code"] == "BR-90"


def test_query_form_invalid_page_not_int(db_client: TestClient, bearer: str) -> None:
    resp = db_client.get(
        "/api/catalog/brands?page=abc", headers=_auth(db_client, bearer)
    )
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["code"] == "BAD_REQUEST"
    assert body["message"].startswith("page: ")  # message 取首违字段「field: msg」


def test_body_form_legal_create(db_client: TestClient, bearer: str) -> None:
    resp = db_client.post(
        "/api/catalog/brands",
        json={"code": "BR-93", "name": "钢筋牌号", "inspectionObjectCode": "OBJ-01", "sortOrder": 3},
        headers=_auth(db_client, bearer),
    )
    assert resp.status_code == 200, resp.text
    row = resp.json()
    assert row["code"] == "BR-93"
    assert row["sortOrder"] == 3
    assert row["createdAt"]


def test_body_form_invalid_missing_code(db_client: TestClient, bearer: str) -> None:
    resp = db_client.post(
        "/api/catalog/brands",
        json={"name": "缺码牌号"},
        headers=_auth(db_client, bearer),
    )
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["code"] == "BAD_REQUEST"
    assert body["message"] == "code: Field required"


def test_path_form_legal_update_scoped_row(db_client: TestClient, bearer: str) -> None:
    _create_brand(db_client, bearer, "BR-91")
    resp = db_client.put(
        "/api/catalog/brands/BR-91",
        json={"name": "混凝土牌号改"},
        headers=_auth(db_client, bearer),
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["name"] == "混凝土牌号改"


def test_path_form_invalid_body_sort_order_not_int(db_client: TestClient, bearer: str) -> None:
    _create_brand(db_client, bearer, "BR-92")
    resp = db_client.put(
        "/api/catalog/brands/BR-92",
        json={"sortOrder": "high"},
        headers=_auth(db_client, bearer),
    )
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["code"] == "BAD_REQUEST"
    assert body["message"] == "sortOrder: Input should be a valid integer"


def test_header_deviation_evidence_401_without_bearer(db_client: TestClient) -> None:
    # 偏离旁证：受保护端点读 Authorization 标头走手工提取，
    # 非 Header 声明参数——缺失时 401 而非 422/400 校验面。
    resp = db_client.get("/api/catalog/brands")
    assert resp.status_code == 401, resp.text
    assert resp.json()["code"] == "INVALID_CREDENTIALS"
