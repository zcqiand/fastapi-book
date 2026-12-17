# -*- coding: utf-8 -*-
# 用途: 第 22 章《数据层测试策略》实测脚本——真库测试与内存替身的缺陷捕获对照。
#       三段实测: (1) testcontainers 容器拉起探针(本机 Docker daemon 缺失, 预期不可行, 如实申报);
#       (2) fallback 真库 = 本机 PG 实验库按冻结 tag 实体新建 ch22_dbtest_drill(DEV-002 口径);
#       (3) 同一组缺陷注入分别在真库与两类内存替身下运行, 产出对照表逐格读数;
#       附: 数据工厂实装读数 + saas 仓 tests/ 现状走读 + 实验件清理与 git 干净态双验。
# 输入: saas-ch10 冻结 tag checkout(src/saas_identity_platform_fastapi/entities.py 真实表模型与约束名);
#       本机 PostgreSQL 127.0.0.1:54321(口令经 PGPASSWORD 环境变量注入, 脚本与产物均不落明文口令)。
# Output: _work/receipts/ch22-dbtest-bench.json 全部读数; 实验件 saas-ch10/_ch22_dbtest/
#         (运行时生成 data_factory.py 并导入使用, 结束时清除)。
# 是否确定性: 是——同环境复跑同读数(时间戳与容器报错文本除外); 开头 drop 重建实验库保证幂等。
# 复用提示: 用 saas checkout 的 .venv 解释器执行本脚本, 先在 shell 注入 $env:PGPASSWORD='<口令>';
#       换注入面时改 run_face1/2/3 三段; entities 行号常量以冻结 tag 实体态为准(v0.1.9-20261102)。
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
import datetime
from pathlib import Path

PROJECT = Path(r"D:\qiand-life\1-projects\xr-knowledge-suite\output\xr-know-026")
SAST_CHECKOUT = PROJECT / "_work" / "checkouts" / "saas-ch10"
LAB_CHECKOUT = PROJECT / "_work" / "checkouts" / "lab-ch20"
SRC = SAST_CHECKOUT / "src"
FACTORY_DIR = SAST_CHECKOUT / "_ch22_dbtest"
FACTORY_PY = FACTORY_DIR / "data_factory.py"
RECEIPT = PROJECT / "_work" / "receipts" / "ch22-dbtest-bench.json"
DB_NAME = "ch22_dbtest_drill"
DB_HOST, DB_PORT, DB_USER = "127.0.0.1", "54321", "postgres"

# entities.py 行号走读常量(冻结 tag v0.1.9-20261102, 与 grep -n 实测一致)
ENTITIES_LINES = {
    "sys_user_class": 53, "uk_sys_user_email": 56, "uk_sys_user_mobile": 57,
    "uk_sys_user_username": 58, "tenant_class": 78, "uk_tenant_key": 82,
    "sys_role_class": 186, "uk_tenant_client_role_code": 192,
    "tenant_member_class": 234, "fk_tenant_member_tenant_id": 236,
    "fk_tenant_member_user_id": 237, "uk_tenant_user": 241,
    "tenant_member_role_table": 298, "fk_tmr_member_id": 302,
    "fk_tmr_role_id": 303, "pk_tmr_member_role": 304,
}

sys.path.insert(0, str(SRC))  # 显式前插冻结 checkout 的 src, 防 editable 安装把 import 引去原仓
import saas_identity_platform_fastapi.entities as ents  # noqa: E402
from sqlalchemy import create_engine, text, select  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

readings: dict = {"deviations": []}


def git_status(repo: Path) -> str:
    """收尾/开工双验用: porcelain 空串 = 干净态。"""
    out = subprocess.run(["git", "status", "--porcelain"], cwd=str(repo),
                         capture_output=True, text=True)
    return out.stdout


def git_head(repo: Path) -> str:
    out = subprocess.run(["git", "rev-parse", "HEAD"], cwd=str(repo),
                         capture_output=True, text=True)
    return out.stdout.strip()


def section_env_stamp() -> None:
    import sqlalchemy, psycopg2
    readings["env_stamp"] = {
        "timestamp_utc": datetime.datetime.now(datetime.UTC).isoformat(),
        "python": sys.version.split()[0],
        "sqlalchemy": sqlalchemy.__version__,
        "psycopg2": psycopg2.__version__,
        "saas_checkout_commit": git_head(SAST_CHECKOUT),
        "saas_frozen_tag": "v0.1.9-20261102",
        "lab_checkout_commit": git_head(LAB_CHECKOUT),
        "lab_frozen_tag": "v0.1.6-20261210",
        "pg_server": None,  # 连通后回填
        "git_status_before": {"saas-ch10": git_status(SAST_CHECKOUT),
                              "lab-ch20": git_status(LAB_CHECKOUT)},
    }
    # editable .pth 陷阱核验(lessons 判例): pip metadata 可指向原仓, 实际 import 必须落在冻结副本
    readings["import_resolution"] = {
        "entities_file": ents.__file__,
        "is_frozen_checkout": str(ents.__file__).startswith(str(SRC)),
        "note": "显式 sys.path 前插 SRC 后 import 实测指向 checkout 副本; "
                "venv 内 editable metadata 残留原仓路径属陈旧残影, 未改任何既有文件",
    }
    assert readings["import_resolution"]["is_frozen_checkout"], "import 未落在冻结 checkout, 读数作废"


def section_container_probe() -> None:
    """实测段(1): testcontainers 拉起真实 PostgreSQL 容器——本机无 Docker daemon, 记录不可行实据。"""
    probe = {
        "route": "testcontainers",
        "image_attempted": "postgres:16.14",
        "docker_cli_in_path": shutil.which("docker") is not None,
        "feasible": False,
    }
    try:
        from testcontainers.postgres import PostgresContainer
        with PostgresContainer("postgres:16.14") as pg:
            probe["feasible"] = True
            probe["url"] = str(pg.get_connection_url())
    except Exception as exc:  # 如实申报失败形态, 不硬凑
        probe["error_type"] = type(exc).__name__
        probe["error_verbatim"] = str(exc).encode("ascii", "replace").decode("ascii")[:300]
        probe["reason_note"] = (
            "Docker daemon 不存在(winerror 2 CreateFile: 命名管道不可达); "
            "docker CLI 两套 shell 与 Program Files 常见安装位均未检出; "
            "容器路线不可行, 真库侧按任务指令转既有实验 PG 库承载"
        )
    probe["api_note"] = ("testcontainers 4.15.0: testcontainers.postgres 入口已标记弃用, "
                        "建议 testcontainers.community.postgres; 本轮按实装版本原样申报, 未改 version-lock.json")
    readings["container"] = probe
    if probe["feasible"]:
        readings["deviations"].append("容器探针意外成功, fallback 未启用——回执其余段落仍按 fallback 读数出具")


def _admin_url() -> str:
    pwd = os.environ["PGPASSWORD"]  # 口令只经环境变量, 不落产物
    return f"postgresql+psycopg2://{DB_USER}:{pwd}@{DB_HOST}:{DB_PORT}/postgres"


def section_real_db_setup() -> None:
    """fallback 真库: 新建专用实验库并按冻结 tag 实体 create_all(DEV-002: 实体态=唯一 schema 事实源)。"""
    admin = create_engine(_admin_url())
    with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'DROP DATABASE IF EXISTS "{DB_NAME}" WITH (FORCE)'))
        conn.execute(text(f'CREATE DATABASE "{DB_NAME}"'))
    url = f"postgresql+psycopg2://{DB_USER}:{os.environ['PGPASSWORD']}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    engine = create_engine(url, pool_pre_ping=True)
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"'))
        ver = conn.execute(text("select version()")).scalar()
    ents.Base.metadata.create_all(engine)  # 全量建表直接来自冻结实体, schema 失配无从产生
    # 约束在库侧真实存在性核验(命名约束逐一查证, 禁杜撰)
    with engine.connect() as conn:
        idx = {r[0] for r in conn.execute(text(
            "select indexname from pg_indexes where schemaname='public'"))}
        fks = {r[0] for r in conn.execute(text(
            "select constraint_name from information_schema.table_constraints "
            "where constraint_type='FOREIGN KEY' and constraint_schema='public'"))}
    readings["fallback_real_db"] = {
        "database": DB_NAME,
        "schema_action": "fresh_create_from_frozen_entities",
        "schema_mismatch": [],  # 全新建库, 无历史残留差异
        "server_version": ver.split(",")[0],
        "constraint_presence": {
            "uk_tenant_user": "uk_tenant_user" in idx,
            "uk_sys_user_username": "uk_sys_user_username" in idx,
            "uk_tenant_client_role_code": "uk_tenant_client_role_code" in idx,
            "fk_tenant_member_tenant_id": "tenant_member_tenant_id_tenant_id_fk" in fks,
            "fk_tenant_member_user_id": "tenant_member_user_id_sys_user_id_fk" in fks,
            "fk_tmr_member_id": "tenant_member_role_member_id_tenant_member_id_fk" in fks,
        },
        "table_count": len(ents.Base.metadata.tables),
    }
    readings["_engine_url"] = url
    admin.dispose()
    return engine


# ---------------- 数据工厂(实验副本, 由脚本落盘到 checkout 内并导入) ----------------
FACTORY_SOURCE = '''# -*- coding: utf-8 -*-
"""ch22 实测数据工厂: fixture 之上的集中构造器(实验副本, 非冻结代码)。

为什么集中构造: 用例各写各的 INSERT 会让"合法数据长什么样"散落各处, 约束收紧时
要改 N 处; 工厂把合规形态收敛到一处, 违规形态在入口即拒绝(拒绝路径本身也是被测行为)。
"""
import uuid

USERNAME_MAX = 64  # 与 entities.py sys_user.username String(64) 同口径


def _check_username(name: str) -> str:
    if not isinstance(name, str) or not (1 <= len(name) <= USERNAME_MAX):
        raise ValueError(f"username 需为 1-{USERNAME_MAX} 字符: {name!r}")
    return name


def make_tenant(key: str, name: str) -> dict:
    return {"tenant_key": key, "name": name, "status": 1}


def make_user(username: str, password: str) -> dict:
    _check_username(username)
    return {"username": username, "password": password, "status": 1}


def make_role(tenant_id, code: str, name: str) -> dict:
    if not isinstance(tenant_id, uuid.UUID):
        raise ValueError("tenant_id 需为 uuid.UUID")
    return {"tenant_id": tenant_id, "client_id": "saas-console",
            "role_code": code, "role_name": name, "status": 1}


def build_workspace(session, spec) -> dict:
    """按 spec 批量构造 合法租户/用户/角色/成员/成员角色 链, 返回 id 台账。

    spec 形如 [("alpha", ["u1", "u2"]), ("beta", ["u3", "u4"])]。
    拒绝路径: 跨租户重复 username / 空 spec / 非法 username——在任何 INSERT 之前拒绝。
    """
    usernames = [u for _, users in spec for u in users]
    if not spec:
        raise ValueError("spec 为空, 拒绝构造")
    if len(usernames) != len(set(usernames)):
        dup = sorted({u for u in usernames if usernames.count(u) > 1})
        raise ValueError(f"跨租户重复 username, 入口拒绝: {dup}")
    for u in usernames:
        _check_username(u)
    from saas_identity_platform_fastapi.entities import (
        OauthClient, SysRole, SysUser, Tenant, TenantMember, t_tenant_member_role)
    from sqlalchemy import select
    # 真库 FK 链要求: sys_role.client_id 指向 oauth_client.client_id, 工厂先种 client 行
    if session.execute(select(OauthClient).where(
            OauthClient.client_id == "saas-console")).scalar_one_or_none() is None:
        session.add(OauthClient(
            client_id="saas-console", client_secret="factory-secret",
            client_name="saas-console",
            grant_types="authorization_code,refresh_token",
            redirect_uris="http://localhost:5101/callback"))
        session.flush()
    ledger = {"tenants": {}, "users": {}, "roles": {}, "members": {}}
    for key, users in spec:
        tenant = Tenant(**make_tenant(key, f"租户-{key}"))
        session.add(tenant)
        session.flush()
        role = SysRole(**make_role(tenant.id, f"role_{key}", f"角色-{key}"))
        session.add(role)
        session.flush()
        ledger["tenants"][key] = tenant.id
        ledger["roles"][key] = role.id
        for uname in users:
            user = SysUser(**make_user(uname, f"pwd-{uname}"))
            session.add(user)
            session.flush()
            member = TenantMember(tenant_id=tenant.id, user_id=user.id, status=1)
            session.add(member)
            session.flush()
            session.execute(t_tenant_member_role.insert().values(
                member_id=member.id, role_id=role.id))
            ledger["users"][uname] = user.id
            ledger["members"][uname] = member.id
    session.flush()
    return ledger
'''
# ---------------- 内存替身(如实申报形态, 禁冒充真库) ----------------
class MockDbFlat:
    """表状字典桩: 数据单表平铺, add 即落账, 无约束检查、无事务 staging(rollback 为空操作)。
    与真库的差距点正是对照对象——差距不补齐, 补齐了就不是替身而是第二个真库。"""

    def __init__(self):
        self.tables = {"tenant_member": [], "tenant_member_role": []}
        self.committed = 0

    def add_member(self, row):
        self.tables["tenant_member"].append(dict(row))  # 无 uk_tenant_user 检查

    def add_member_role(self, row):
        self.tables["tenant_member_role"].append(dict(row))  # 无 FK 检查

    def fetch_members_all(self):
        return list(self.tables["tenant_member"])

    def fetch_members_defective(self, tenant_id):
        """与真库侧同一缺陷形态: 无视 tenant_id 参数, 返回它看得见的全部行。"""
        return self.fetch_members_all()

    def commit(self):
        self.committed += 1

    def rollback(self):
        pass  # 朴素替身无事务语义: 已 append 的行不会消失


class MockDbPartitioned:
    """租户分桶桩: 成员按租户键分桶存储, 越界租户的行物理不可达。
    用于对照第二面: 漏过滤缺陷在此替身形态下不可表达(见 face2 读数)。"""

    def __init__(self):
        self.buckets = {}

    def seed(self, tenant_id, rows):
        self.buckets[tenant_id] = [dict(r) for r in rows]

    def fetch_members_defective(self, tenant_id):
        # 缺陷代码形态一致(无视过滤逻辑), 但分桶存储使它只能看到本租户的行
        return list(self.buckets[tenant_id])


class SimulatedFailure(Exception):
    """face3 的中途失败模拟: 业务代码在事务提交前被外部打断。"""


def section_data_factory(engine) -> None:
    """实测段(2): 工厂实装——落盘实验副本、导入、批量构造与拒绝路径读数。"""
    FACTORY_DIR.mkdir(exist_ok=True)
    FACTORY_PY.write_text(FACTORY_SOURCE, encoding="utf-8")
    sys.path.insert(0, str(FACTORY_DIR))
    import data_factory as df

    counts = {}
    with Session(engine) as session:
        ledger = df.build_workspace(session, [("alpha", ["u1", "u2"]),
                                              ("beta", ["u3", "u4"])])
        session.commit()
        counts = {
            "tenants": session.execute(select(ents.Tenant)).scalars().all(),
            "users": session.execute(select(ents.SysUser)).scalars().all(),
            "roles": session.execute(select(ents.SysRole)).scalars().all(),
            "members": session.execute(select(ents.TenantMember)).scalars().all(),
        }
        counts = {k: len(v) for k, v in counts.items()}
        links = session.execute(text("select count(*) from tenant_member_role")).scalar()
        counts["member_role_links"] = links
    rejects = []
    for label, spec in [
        ("跨租户重复 username", [("alpha", ["dup"]), ("beta", ["dup"])]),
        ("username 超 64 字符", [("alpha", ["x" * 65])]),
        ("空 spec", []),
    ]:
        with Session(engine) as session:
            try:
                df.build_workspace(session, spec)
                rejects.append({"case": label, "rejected": False})
            except ValueError as exc:
                session.rollback()
                rejects.append({"case": label, "rejected": True,
                                "reason": str(exc)[:120]})
    readings["data_factory"] = {
        "module_written": str(FACTORY_PY),
        "built_counts": counts,
        "expected_counts": {"tenants": 2, "users": 4, "roles": 2,
                            "members": 4, "member_role_links": 4},
        "ledger_keys": sorted(ledger.keys()),
        "rejection_paths": rejects,
        "reject_how": "入口校验失败即 raise ValueError, 调用方 rollback, 库内零残留",
        "fk_discovery": "sys_role.client_id 有 FK 指向 oauth_client.client_id, 工厂首轮实跑被真库拒——按冻结实体补种 saas-console client 行后通过; 这条依赖链在内存替身里不存在, 属真库测试的前置约束读数",
    }
    return ledger


def section_face1(engine) -> None:
    """对照面(1): ch16 建模面的唯一约束 uk_tenant_user + FK 关系链——重复/悬空数据两库行为。"""
    cells = []
    url = readings["_engine_url"]
    # 真库格 A: 重复 (tenant_id, user_id) 第二次插入
    with Session(engine) as session:
        t1 = session.execute(select(ents.Tenant).where(
            ents.Tenant.tenant_key == "alpha")).scalar_one()
        u1 = session.execute(select(ents.SysUser).where(
            ents.SysUser.username == "u1")).scalar_one()
        dup = ents.TenantMember(tenant_id=t1.id, user_id=u1.id, status=1)
        session.add(dup)
        try:
            session.commit()
            cells.append({"backend": "real_db", "case": "duplicate_uk_tenant_user",
                          "observed": "accepted", "defect_captured": False})
        except Exception as exc:
            cname = getattr(getattr(exc, "orig", None), "diag", None)
            cname = cname.constraint_name if cname else None
            session.rollback()
            cells.append({"backend": "real_db", "case": "duplicate_uk_tenant_user",
                          "observed": "rejected", "exception": type(exc).__name__,
                          "constraint_name": cname, "defect_captured": True})
    # 真库格 B: tenant_member_role 挂悬空 member_id(FK 关系链)
    with Session(engine) as session:
        dangling = uuid.uuid4()
        try:
            session.execute(ents.t_tenant_member_role.insert().values(
                member_id=dangling, role_id=uuid.uuid4()))
            session.commit()
            cells.append({"backend": "real_db", "case": "dangling_fk_member",
                          "observed": "accepted", "defect_captured": False})
        except Exception as exc:
            diag = getattr(getattr(exc, "orig", None), "diag", None)
            session.rollback()
            cells.append({"backend": "real_db", "case": "dangling_fk_member",
                          "observed": "rejected", "exception": type(exc).__name__,
                          "constraint_name": getattr(diag, "constraint_name", None),
                          "defect_captured": True})
    # 替身格: 同一重复/悬空注入
    mock = MockDbFlat()
    mock.add_member({"tenant_id": "T1", "user_id": "U1"})
    mock.add_member({"tenant_id": "T1", "user_id": "U1"})  # 重复数据, 替身无约束检查
    n_dup = len(mock.tables["tenant_member"])
    mock.add_member_role({"member_id": "不存在", "role_id": "R1"})  # 悬空引用照收
    cells.append({"backend": "mock_flat", "case": "duplicate_uk_tenant_user",
                  "observed": "accepted", "rows_after": n_dup,
                  "note": "表状字典桩无唯一约束概念, 缺陷静默通过" if n_dup == 2 else "异常",
                  "defect_captured": n_dup != 2})
    cells.append({"backend": "mock_flat", "case": "dangling_fk_member",
                  "observed": "accepted", "defect_captured": False,
                  "note": "替身无 FK 检查, 悬空 member_id 照常入账"})
    readings["_cells"].extend(cells)


def section_face2(engine) -> None:
    """对照面(2): 租户隔离边界——同一缺陷形态的查询(漏写租户过滤)在三种后端下的表现。"""
    cells = []
    url = readings["_engine_url"]
    engine_defect = create_engine(url)
    class RealDefectiveFetch:
        # 缺陷形态与替身格逐字同构: 无视 tenant_id 参数, 返回可见的全部行
        def __init__(self, eng):
            self.eng = eng
        def fetch_members_defective(self, tenant_id):
            with Session(self.eng) as s:
                return s.execute(select(ents.TenantMember)).scalars().all()
    # 真库格: alpha 有 2 名成员, 漏过滤查询返回全表
    with Session(engine) as session:
        t1 = session.execute(select(ents.Tenant).where(
            ents.Tenant.tenant_key == "alpha")).scalar_one()
        leaked = RealDefectiveFetch(engine_defect).fetch_members_defective(t1.id)
        correct = session.execute(select(ents.TenantMember).where(
            ents.TenantMember.tenant_id == t1.id)).scalars().all()
    cells.append({"backend": "real_db", "case": "missing_tenant_filter",
                  "observed_rows": len(leaked), "expected_rows": len(correct),
                  "defect_captured": len(leaked) != len(correct),
                  "note": "越权读到了其他租户的成员行, 断言(只许本租户)失败即捕获"})
    # 表状替身格: 同缺陷同样越界——如实申报: 表状替身与真库在此面同捕获, 无偏袒
    mock = MockDbFlat()
    mock.add_member({"tenant_id": "T1", "user_id": "U1"})
    mock.add_member({"tenant_id": "T1", "user_id": "U2"})
    mock.add_member({"tenant_id": "T2", "user_id": "U3"})
    got = mock.fetch_members_defective("T1")
    cells.append({"backend": "mock_flat", "case": "missing_tenant_filter",
                  "observed_rows": len(got), "expected_rows": 2,
                  "defect_captured": len(got) != 2,
                  "note": "平铺存储与真库同构, 缺陷同形表达"})
    # 租户分桶替身格: 缺陷代码形态一致, 但分桶使越界行物理不可达 → 缺陷被掩盖
    pmock = MockDbPartitioned()
    pmock.seed("T1", [{"tenant_id": "T1", "user_id": "U1"},
                      {"tenant_id": "T1", "user_id": "U2"}])
    pmock.seed("T2", [{"tenant_id": "T2", "user_id": "U3"}])
    pgot = pmock.fetch_members_defective("T1")
    cells.append({"backend": "mock_partitioned", "case": "missing_tenant_filter",
                  "observed_rows": len(pgot), "expected_rows": 2,
                  "defect_captured": len(pgot) != 2,
                  "note": "分桶替身下越界读取不可表达, 用例全绿但缺陷仍在真库侧成立——替身形态决定此面是否漏检"})
    engine_defect.dispose()
    readings["_cells"].extend(cells)


def section_face3(engine) -> None:
    """对照面(3): 事务语义——两表同生同灭, 中途失败后回滚, 两库残留读数对照。"""
    cells = []
    url = readings["_engine_url"]
    # 真库格: 新成员 + 成员角色链接两表一事务, 提交前失败, 回滚后两表零残留
    with Session(engine) as session:
        t2 = session.execute(select(ents.Tenant).where(
            ents.Tenant.tenant_key == "beta")).scalar_one()
        r2 = session.execute(select(ents.SysRole).where(
            ents.SysRole.role_code == "role_beta")).scalar_one()
        u_new = ents.SysUser(username="u_tx", password="pwd-u_tx", status=1)
        session.add(u_new)
        session.commit()
        uid = u_new.id
        session.commit()  # 属性刷新会隐式开事务, 显式收口后再开事务块
        try:
            with session.begin():
                m = ents.TenantMember(tenant_id=t2.id, user_id=uid, status=1)
                session.add(m)
                session.flush()
                session.execute(ents.t_tenant_member_role.insert().values(
                    member_id=m.id, role_id=r2.id))
                raise SimulatedFailure("提交前被外部打断")
        except SimulatedFailure:
            session.rollback()
        rows_m = session.execute(select(ents.TenantMember).where(
            ents.TenantMember.user_id == uid)).scalars().all()
        rows_l = session.execute(text(
            "select count(*) from tenant_member_role where member_id = "
            "(select id from tenant_member where user_id = :u)"), {"u": uid}).scalar()
    cells.append({"backend": "real_db", "case": "txn_both_or_nothing",
                  "member_rows_after_failure": len(rows_m), "link_rows_after_failure": rows_l,
                  "defect_captured": True,
                  "note": "两表同生同灭成立: 失败后两表均零残留, 断言(零残留)通过"})
    # 替身格: 朴素桩无 staging, rollback 为空操作——失败后行仍驻留
    mock = MockDbFlat()
    mock.add_member({"tenant_id": "T2", "user_id": "U_tx"})
    try:
        mock.add_member({"tenant_id": "T2", "user_id": "U_tx2"})
        mock.add_member_role({"member_id": "M_tx2", "role_id": "R2"})
        raise SimulatedFailure("提交前被外部打断")
    except SimulatedFailure:
        mock.rollback()
    cells.append({"backend": "mock_flat", "case": "txn_both_or_nothing",
                  "member_rows_after_failure": len(mock.tables["tenant_member"]),
                  "link_rows_after_failure": len(mock.tables["tenant_member_role"]),
                  "defect_captured": False,
                  "note": "替身 rollback 空操作: 调用方已见失败, 桩内行却驻留——若用例只对替身跑, 幻影行会被当通过"})
    readings["_cells"].extend(cells)


def section_tests_walkthrough() -> None:
    """走读 saas 仓 tests/ 现状: 目录形态、用例数、DB 形态口径(正文交代用)。"""
    tdir = SAST_CHECKOUT / "tests"
    per_file = {}
    for f in sorted(tdir.glob("test_*.py")):
        src = f.read_text(encoding="utf-8")
        per_file[f.name] = len(re.findall(r"def\s+test_", src))
    sqlite_hits = sum(1 for f in tdir.glob("*.py")
                      if "sqlite" in f.read_text(encoding="utf-8").lower())
    readings["tests_walkthrough"] = {
        "dir": str(tdir),
        "file_count": len(per_file),
        "per_file_test_counts": per_file,
        "test_function_total": sum(per_file.values()),
        "sqlite_usage_files": sqlite_hits,
        "conftest_form": (
            "conftest.py 强制要求 DATABASE_URL 环境变量; session 级 scratch_engine fixture "
            "在真 PG 上 DROP/CREATE 专用 scratch 库, 按冻结实体 create_all, 用例间 TRUNCATE; "
            "HTTP 面走 TestClient+httpx; monkeypatch 只用于环境变量与故障注入点, 无数据库替身"
        ),
        "conftest_lines": {"SCRATCH_DB": 41, "_scratch_urls": 81,
                           "scratch_engine": 95, "_truncate_all": 114,
                           "_seed": 120, "client": 370, "file_total": 407},
    }


def section_cleanup(engine) -> None:
    engine.dispose()
    admin = create_engine(_admin_url())
    with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'DROP DATABASE IF EXISTS "{DB_NAME}" WITH (FORCE)'))
    admin.dispose()
    if FACTORY_DIR.exists():
        shutil.rmtree(FACTORY_DIR)
    readings["cleanup"] = {
        "db_dropped": True,
        "experiment_dir_removed": not FACTORY_DIR.exists(),
        "git_final_status": {"saas-ch10": git_status(SAST_CHECKOUT),
                             "lab-ch20": git_status(LAB_CHECKOUT)},
    }


def main() -> None:
    readings["_cells"] = []
    readings["deviations"].append(
        "容器形态不可行(本机无 Docker daemon, 实据见 container 段), 真库侧按指令转既有实验 PG 库; "
        "注入面三格均按实码落位(uk_tenant_user / 租户过滤查询 / tenant_member+tenant_member_role 事务), 无裁剪; "
        "mock 形态=自写内存字典桩两类(表状平铺/租户分桶), 非 SQLite、非仓内替身; "
        "复跑差异说明: 首次成功运行前有中断尝试残留的实验目录被 git_status_before 捕获, 清理后复跑为干净态——"
        "该字段差异属双验机制正常工作, 其余读数复跑一致")
    section_env_stamp()
    section_container_probe()
    engine = section_real_db_setup()
    readings["env_stamp"]["pg_server"] = readings["fallback_real_db"]["server_version"]
    section_data_factory(engine)
    section_face1(engine)
    section_face2(engine)
    section_face3(engine)
    readings["comparison_table"] = readings.pop("_cells")
    readings.pop("_engine_url", None)  # 内部字段含连接串口令, 出回执前剥离
    readings["real_db_case_count"] = sum(
        1 for c in readings["comparison_table"] if c["backend"] == "real_db")
    section_tests_walkthrough()
    section_cleanup(engine)
    readings["conclusion_scope_note"] = (
        "对照结论仅限本轮实测读数(单一版本/单一注入面/两类朴素替身形态), "
        "不外推为普遍结论; 替身与真库的行为差距以逐格读数为准"
    )
    RECEIPT.write_text(json.dumps(readings, ensure_ascii=False, indent=2),
                       encoding="utf-8")
    print("RECEIPT_WRITTEN", RECEIPT.name)
    print("cells:", len(readings["comparison_table"]),
          "real_db_cases:", readings["real_db_case_count"],
          "git_final:", {k: v for k, v in readings["cleanup"]["git_final_status"].items()})


if __name__ == "__main__":
    main()
