# -*- coding: utf-8 -*-
# 用途: ch18 N+1 复现与优化量化实测——四跳链 TenantMember ->(tenant_member_role)-> SysRole ->(sys_role_menu)-> SysMenu
#       三条路线(懒加载/预加载/拆查询)在同一查询面(取齐该租户 40 名成员的角色-菜单关联全集)对照
# 输入: saas checkout 冻结 tag v0.1.9-20261102 的 entities.py(建表与实体, 逐字不改) + 本机 PostgreSQL 127.0.0.1:54321
#       口令经 PGPASSWORD 环境变量注入, 本文件连接串零口令
# Output: <输出目录>/ch18-n1-results.json(实测读数) + <输出目录>/ch18-n1-sql-log-a.json(懒加载路线全量语句日志)
# 是否确定性: 数据规模与 SQL 条数确定性; elapsed_ms 为单机毫秒读数, 随负载波动
# 复用提示: 换 DB 名与实体路径即可复跑; 每次先 DROP/CREATE 重建实验库, 不碰任何业务库
import json
import os
import platform
import subprocess
import sys
import time
import uuid
from collections import defaultdict

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = sys.argv[1] if len(sys.argv) > 1 else RECEIPT_DIR
SAAS_CHECKOUT = r"D:\qiand-life\1-projects\xr-knowledge-suite\output\xr-know-026\_work\checkouts\saas-ch10"
SAAS_SRC = os.path.join(SAAS_CHECKOUT, "src")
ENTITIES_PATH = os.path.join(SAAS_SRC, "saas_identity_platform_fastapi", "entities.py")
SAAS_TAG = "v0.1.9-20261102"

PG_HOST, PG_PORT, DB_NAME, DB_USER = "127.0.0.1", 54321, "ch18_n1_drill", "postgres"
# 零口令形态: 只面向本实验库, 口令运行期由 libpq 从 PGPASSWORD 环境变量读取
DB_URL_MASKED = f"postgresql+psycopg2://{DB_USER}:****@{PG_HOST}:{PG_PORT}/{DB_NAME}"

# 实体按文件路径直载, 不走包 __init__, 避免拉起 app 配置
import importlib.util
_spec = importlib.util.spec_from_file_location("ch18_entities", ENTITIES_PATH)
entities = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(entities)
Base = entities.Base
OauthClient, Tenant, SysUser = entities.OauthClient, entities.Tenant, entities.SysUser
TenantMember, SysRole, SysMenu = entities.TenantMember, entities.SysRole, entities.SysMenu
t_tenant_member_role = entities.t_tenant_member_role
t_sys_role_menu = entities.t_sys_role_menu

import sqlalchemy
from sqlalchemy import event, select, text
from sqlalchemy.orm import Session, selectinload

DB_URL_RUNTIME = f"postgresql+psycopg2://{DB_USER}:{os.environ.get('PGPASSWORD', '')}@{PG_HOST}:{PG_PORT}/{DB_NAME}"


def recreate_db():
    # 先连维护库 postgres 做重建; libpq 自动读 PGPASSWORD, 口令不落任何文件
    import psycopg2
    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname="postgres", user=DB_USER)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(f"DROP DATABASE IF EXISTS {DB_NAME} WITH (FORCE)")
    cur.execute(f"CREATE DATABASE {DB_NAME}")
    cur.close()
    conn.close()


def recreate_schema(engine):
    # 实体 server_default 用 uuid_generate_v4(), 建表前先补扩展
    with engine.connect() as conn:
        conn.execution_options(isolation_level="AUTOCOMMIT")
        conn.execute(text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"'))
    Base.metadata.create_all(engine)


def seed(session):
    # 最小合法值补齐必填列; 表名/键名来自在档实体, 逐字不改
    client = OauthClient(
        client_id="web-client",
        client_secret="ch18-drill-secret",
        client_name="ch18实验客户端",
        grant_types="authorization_code,refresh_token",
        redirect_uris="http://localhost/callback",
    )
    tenant = Tenant(tenant_key="ch18-drill", name="ch18 N+1 实验租户")
    session.add_all([client, tenant])
    session.flush()
    tenant_id, client_id = tenant.id, client.client_id
    users = [
        SysUser(username=f"u{i:03d}", password="x", email=f"u{i:03d}@example.com")
        for i in range(1, 41)
    ]
    session.add_all(users)
    session.flush()
    members = [
        TenantMember(tenant_id=tenant_id, user_id=u.id, member_name=u.username, status=1)
        for u in users
    ]
    roles = [
        SysRole(tenant_id=tenant_id, client_id=client_id, role_code=code, role_name=name)
        for code, name in (("admin", "管理员"), ("operator", "操作员"))
    ]
    # 5 根(parent_id=零值 UUID) + 每根挂 3 子 = 20 菜单; 根 type=1 目录, 子 type=2 菜单
    roots = [
        SysMenu(client_id=client_id, parent_id=uuid.UUID(int=0), title=f"根菜单{i}", type=1, sort_order=i)
        for i in range(1, 6)
    ]
    session.add_all(members + roles + roots)
    session.flush()
    children = []
    k = 0
    for r in roots:
        for j in range(3):
            k += 1
            children.append(SysMenu(client_id=client_id, parent_id=r.id, title=f"子菜单{k}", type=2, sort_order=j))
    session.add_all(children)
    session.flush()
    # 关联表为 core Table, 走 insert() 批插: 每成员 x 2 角色 = 80 行
    session.execute(
        t_tenant_member_role.insert(),
        [{"member_id": m.id, "role_id": r.id} for m in members for r in roles],
    )
    # 每角色授权全部 20 菜单 = 40 行
    all_menus = session.execute(select(SysMenu.id).where(SysMenu.client_id == client_id)).scalars().all()
    assert len(all_menus) == 20, f"sys_menu 应为 20 行, 实得 {len(all_menus)}"
    session.execute(
        t_sys_role_menu.insert(),
        [{"role_id": r.id, "menu_id": mid} for r in roles for mid in all_menus],
    )
    session.commit()
    return tenant_id


class SqlRecorder:
    # before_cursor_execute 对每条落到数据库的 SQL 计一次, 并按需留档语句全文
    def __init__(self, engine):
        self.n = 0
        self.statements = []
        event.listen(engine, "before_cursor_execute", self._on_sql)

    def _on_sql(self, conn, cursor, statement, parameters, context, executemany):
        self.n += 1
        self.statements.append(statement)

    def reset(self):
        self.n = 0
        self.statements = []


def classify_stage(statement):
    # 按语句触及的表分组: 菜单补查/角色补查/成员主查询
    if "sys_menu" in statement:
        return "menu_fetch"
    if "sys_role" in statement:
        return "role_fetch"
    return "member_main"


def run_round(engine, rec, route, tenant_id, collect_log=False):
    # 每轮新 Session 隔离身份映射; 遍历成员取齐角色-菜单全集, 读数三项同轮产出
    rec.reset()  # 语句留档与本轮计数同源, 只含本轮发出的语句
    result = {}
    t0 = time.perf_counter()
    with Session(engine) as session:
        if route == "lazy":
            # 懒加载复现: 主查询 1 条, 访问 .role / .menu 时逐对象补查
            members = session.execute(
                select(TenantMember).where(TenantMember.tenant_id == tenant_id)
            ).scalars().all()
            for m in members:
                menus = set()
                for role in m.role:          # secondary=tenant_member_role 懒加载
                    for menu in role.menu:   # secondary=sys_role_menu 懒加载
                        menus.add(menu.id)
                result[m.id] = menus
        elif route == "selectin":
            # 预加载: 查询期施加 loader options, 不改在档实体
            members = session.execute(
                select(TenantMember)
                .where(TenantMember.tenant_id == tenant_id)
                .options(selectinload(TenantMember.role).selectinload(SysRole.menu))
            ).scalars().all()
            for m in members:
                menus = set()
                for role in m.role:
                    for menu in role.menu:
                        menus.add(menu.id)
                result[m.id] = menus
        else:
            # 拆查询: 与实码 me_impl.py 平铺形态同款, 租户域拓展; 内存装配
            member_ids = session.execute(
                select(TenantMember.id).where(TenantMember.tenant_id == tenant_id)
            ).scalars().all()
            mr_rows = session.execute(
                select(t_tenant_member_role.c.member_id, t_tenant_member_role.c.role_id)
                .where(t_tenant_member_role.c.member_id.in_(member_ids))
            ).all()
            role_ids = sorted({rid for _, rid in mr_rows})
            rm_rows = session.execute(
                select(t_sys_role_menu.c.role_id, t_sys_role_menu.c.menu_id)
                .where(t_sys_role_menu.c.role_id.in_(role_ids))
            ).all()
            menu_ids = sorted({mid for _, mid in rm_rows})
            menus = session.execute(
                select(SysMenu).where(SysMenu.id.in_(menu_ids))
            ).scalars().all()
            roles_of = defaultdict(set)
            for mid, rid in mr_rows:
                roles_of[mid].add(rid)
            menus_of = defaultdict(set)
            for rid, mnid in rm_rows:
                menus_of[rid].add(mnid)
            for mid in member_ids:
                s = set()
                for rid in roles_of[mid]:
                    s |= menus_of[rid]
                result[mid] = s
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    out = {"sql_count": rec.n, "elapsed_ms": elapsed_ms}
    if collect_log:
        out["statements"] = list(rec.statements)
    out["member_menus"] = {str(k): sorted(str(x) for x in v) for k, v in result.items()}
    return out


def git(args):
    return subprocess.run(
        ["git", "-C", SAAS_CHECKOUT] + args,
        capture_output=True, encoding="utf-8", errors="replace"
    ).stdout.strip()


def main():
    started = datetime_utc()
    status_at_start = git(["status", "--porcelain"])
    assert status_at_start == "", f"开工前 checkout 必须干净, 实得: {status_at_start!r}"
    head = git(["rev-parse", "HEAD"])
    tag = git(["describe", "--tags", "--exact-match"])

    recreate_db()
    engine = sqlalchemy.create_engine(DB_URL_RUNTIME)
    recreate_schema(engine)
    rec = SqlRecorder(engine)

    with Session(engine) as session:
        tenant_id = seed(session)

    # seed 行数核对
    counts = {}
    with engine.connect() as conn:
        for table in ("oauth_client", "tenant", "sys_user", "tenant_member",
                      "sys_role", "tenant_member_role", "sys_menu", "sys_role_menu"):
            counts[table] = conn.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()

    routes = {}
    for name in ("lazy", "selectin", "split"):
        run_round(engine, rec, name, tenant_id)  # warmup 1 轮, 不计入正式读数
        rounds = []
        for i in range(3):
            r = run_round(engine, rec, name, tenant_id, collect_log=(name == "lazy" and i == 0))
            rounds.append(r)
        routes[name] = {"rounds": rounds}

    # 正确性核对: 三路线对每成员聚合到的菜单 id 集合逐一相等
    base = routes["lazy"]["rounds"][0]["member_menus"]
    eq_sel = routes["selectin"]["rounds"][0]["member_menus"] == base
    eq_split = routes["split"]["rounds"][0]["member_menus"] == base
    correctness = {
        "lazy_vs_selectin_equal": eq_sel,
        "lazy_vs_split_equal": eq_split,
        "member_count": len(base),
        "menus_per_member": sorted({len(v) for v in base.values()}),
        "assert": "PASS" if (eq_sel and eq_split and len(base) == 40) else "FAIL",
    }

    # 懒加载路线阶段分组计数(取留档轮)
    log_a = routes["lazy"]["rounds"][0]["statements"]
    stage_counts = defaultdict(int)
    for st in log_a:
        stage_counts[classify_stage(st)] += 1

    with engine.connect() as conn:
        pg_version = conn.exec_driver_sql("SELECT version()").scalar()

    results = {
        "timestamp": started,
        "env_stamp": {
            "saas_head": head,
            "tag": tag,
            "expected_tag": SAAS_TAG,
            "status_at_start": status_at_start,
            "venv_python": sys.executable,
            "installed": {
                "sqlalchemy": sqlalchemy.__version__,
                "psycopg2": __import__("psycopg2").__version__.split()[0],
                "python": platform.python_version(),
            },
            "pinned": {"sqlalchemy": "2.1.1", "psycopg2-binary": "2.9.13", "python": "3.11"},
            "pg_version": pg_version,
            "db_url_masked": DB_URL_MASKED,
        },
        "seed": {
            "rows": counts,
            "note": "oauth_client 1(client_id='web-client')/tenant 1/sys_user 40/tenant_member 40(同租户 status=1)/"
                    "sys_role 2(admin/operator, web-client)/tenant_member_role 80(每成员x2角色)/"
                    "sys_menu 20(5根 parent_id=零值UUID + 15子挂根下, 根type=1子type=2)/sys_role_menu 40(每角色授权全部20菜单)",
        },
        "routes": {
            name: {
                "rounds": [
                    {k: r[k] for k in ("sql_count", "elapsed_ms")} for r in rs["rounds"]
                ],
                "log_collected_on_round": 1 if name == "lazy" else None,
            }
            for name, rs in routes.items()
        },
        "lazy_stage_counts": dict(stage_counts),
        "correctness": correctness,
        "timer": "time.perf_counter 毫秒",
        "sql_counter": "event.listen(engine, 'before_cursor_execute') 计数",
        "warmup_note": "每路线先跑 1 轮 warmup(仅热身不计入正式读数), 随后 3 轮正式读数如实记录; 每轮新 Session 隔离身份映射",
    }
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "ch18-n1-results.json"), "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    with open(os.path.join(OUT_DIR, "ch18-n1-sql-log-a.json"), "w", encoding="utf-8") as f:
        json.dump({"route": "lazy", "round": 1, "total": len(log_a), "statements": log_a}, f, ensure_ascii=False, indent=2)
    print(json.dumps({
        "head": head, "tag": tag, "seed_rows": counts,
        "routes": results["routes"], "lazy_stage_counts": dict(stage_counts),
        "correctness": correctness, "pg_version": pg_version,
    }, ensure_ascii=False, indent=1))
    engine.dispose()


def datetime_utc():
    return time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())


if __name__ == "__main__":
    main()
