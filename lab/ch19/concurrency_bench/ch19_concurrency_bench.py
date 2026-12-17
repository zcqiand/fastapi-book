# -*- coding: utf-8 -*-
# 用途: ch19 并发冲突注入实测三段——(1)状态双写事务边界源码走读 (2)角色绑定全量覆盖走读
#       (3)双路线交错写实测: 路线A无锁复现(冻结基线实码形态, 静默覆盖) vs 路线B乐观锁对照(本章实验副本)
# 输入: saas checkout 冻结 tag v0.1.9-20261102 的 members_impl.py/assemble.py/entities.py(只读逐字不改)
#       + 本机 PostgreSQL 127.0.0.1:54321; 口令经 PGPASSWORD 环境变量注入, 本文件连接串零口令
# Output: 同目录 ch19-concurrency-bench.json(走读断言+双路线逐发读数+收尾 git 状态)
#         + _work/frags-ch019/frag-c1-code.md / frag-c2-code.md / frag-c3-code.md(脚本从 checkout 逐字切片)
# 是否确定性: 走读断言与双路线交错序读数确定性(同库态同输出); 无计时读数
# 复用提示: 换 DB 名与切片规格即可复跑; 每次先 DROP/CREATE 重建实验库 ch19_txn_drill, 不碰任何业务库;
#           乐观锁对照表 member_lock 为本章实验件, 只建在本实验库
import json
import os
import platform
import subprocess
import sys
import time

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(RECEIPT_DIR))  # output/xr-know-026
FRAGS_DIR = os.path.join(PROJECT_ROOT, "_work", "frags-ch019")
SAAS_CHECKOUT = os.path.join(PROJECT_ROOT, "_work", "checkouts", "saas-ch10")
SAAS_SRC = os.path.join(SAAS_CHECKOUT, "src")
IMPL_DIR = os.path.join(SAAS_SRC, "saas_identity_platform_fastapi")
SAAS_TAG = "v0.1.9-20261102"

PG_HOST, PG_PORT, DB_NAME, DB_USER = "127.0.0.1", 54321, "ch19_txn_drill", "postgres"
# 零口令形态: 只面向本实验库, 口令运行期由 libpq 从 PGPASSWORD 环境变量读取
DB_URL_MASKED = f"postgresql+psycopg2://{DB_USER}:****@{PG_HOST}:{PG_PORT}/{DB_NAME}"

sys.path.insert(0, SAAS_SRC)
import saas_identity_platform_fastapi.entities as entities  # noqa: E402

import sqlalchemy  # noqa: E402
from sqlalchemy import select, text  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

DB_URL_RUNTIME = f"postgresql+psycopg2://{DB_USER}:{os.environ.get('PGPASSWORD', '')}@{PG_HOST}:{PG_PORT}/{DB_NAME}"

# ---------------------------------------------------------------- 走读段(段①段②)

MEMBERS_IMPL = os.path.join(IMPL_DIR, "impl", "members_impl.py")
ASSEMBLE = os.path.join(IMPL_DIR, "impl", "assemble.py")
ENTITIES = os.path.join(IMPL_DIR, "entities.py")


def read_lines(path):
    with open(path, "r", encoding="utf-8") as f:
        return f.read().splitlines()


def slice1(path, start, end):
    # 行号 1-based 闭区间切片
    return read_lines(path)[start - 1 : end]


def check(name, block, needles):
    joined = chr(10).join(block)  # 子串断言跨行判断, 行列表先拼成全文
    hits = {n: (n in joined) for n in needles}
    ok = all(hits.values())
    return {"target": name, "assert_pass": ok, "needles": hits, "verbatim": block}


def walk_section():
    # 段①: 状态双写事务边界(members_impl 330-346 全方法) + 状态四值字典仓内口径(assemble 25-32 / 50-60)
    # + 实体行(entities 64=SysUser.status / 248=TenantMember.status)
    status_method = slice1(MEMBERS_IMPL, 330, 346)
    assert len(status_method) == 17, f"members_impl 330-346 应 17 行, 实得 {len(status_method)}"
    w1 = check(
        "members_impl.py:330-346 tenant_members_change_tenant_user_status 全方法",
        status_method,
        [
            "async def tenant_members_change_tenant_user_status(",
            "member.status = db_status",
            "user.status = db_status",
            "session.commit()",
        ],
    )
    from_db = slice1(ASSEMBLE, 25, 32)
    w2 = check(
        "assemble.py:25-32 member_status_from_db",
        from_db,
        ["def member_status_from_db", 'TenantMemberStatus("suspended")', 'return TenantMemberStatus("disabled")'],
    )
    to_db = slice1(ASSEMBLE, 50, 60)
    w3 = check(
        "assemble.py:50-60 注释+_MEMBER_STATUS_TO_DB+member_status_to_db",
        to_db,
        ['"active": 1', '"invited": 2', '"suspended": 3', '"disabled": 0', "def member_status_to_db"],
    )
    # 段②: 角色绑定全量覆盖(members_impl 295-328 全方法, 先清后插+一次 commit)
    roles_method = slice1(MEMBERS_IMPL, 295, 328)
    assert len(roles_method) == 34, f"members_impl 295-328 应 34 行, 实得 {len(roles_method)}"
    w4 = check(
        "members_impl.py:295-328 tenant_members_assign_tenant_member_roles 全方法",
        roles_method,
        [
            "async def tenant_members_assign_tenant_member_roles(",
            "全量替换：先清后插",
            "delete(t_tenant_member_role)",
            "t_tenant_member_role.insert().values(member_id=member.id, role_id=role_id)",
            "session.commit()",
        ],
    )
    user_status_line = slice1(ENTITIES, 64, 64)
    w5 = check(
        "entities.py:64 SysUser.status",
        user_status_line,
        ["status: Mapped[int] = mapped_column(SmallInteger", "server_default=text('1')"],
    )
    member_status_line = slice1(ENTITIES, 248, 248)
    w6 = check(
        "entities.py:248 TenantMember.status",
        member_status_line,
        ["status: Mapped[int] = mapped_column(SmallInteger", "server_default=text('1')"],
    )
    walks = [w1, w2, w3, w4, w5, w6]
    failed = [w["target"] for w in walks if not w["assert_pass"]]
    assert not failed, f"走读断言失败: {failed}"
    return walks


def write_frag(filename, title, source, body_lines):
    # 围栏片段: 头行 + 逐字正文 + 收栏; 正文从 checkout 切片保证逐字节
    lines = [f'```python {{title="{title}" source="{source}"}}']
    lines.extend(body_lines)
    lines.append("```")
    path = os.path.join(FRAGS_DIR, filename)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")
    return path


def write_verbatim_frags():
    os.makedirs(FRAGS_DIR, exist_ok=True)
    c1 = slice1(ASSEMBLE, 25, 32) + [""] + slice1(ASSEMBLE, 50, 60)
    p1 = write_frag(
        "frag-c1-code.md",
        "代码清单19-1: 状态四值字典（逐字档）",
        "src/saas_identity_platform_fastapi/impl/assemble.py（冻结 tag v0.1.9-20261102，逐字档）",
        c1,
    )
    c2 = slice1(MEMBERS_IMPL, 330, 346)
    p2 = write_frag(
        "frag-c2-code.md",
        "代码清单19-2: 成员状态切换双写段（逐字档）",
        "src/saas_identity_platform_fastapi/impl/members_impl.py（冻结 tag v0.1.9-20261102，逐字档）",
        c2,
    )
    c3 = slice1(MEMBERS_IMPL, 295, 328)
    p3 = write_frag(
        "frag-c3-code.md",
        "代码清单19-3: 角色绑定全量覆盖段（逐字档）",
        "src/saas_identity_platform_fastapi/impl/members_impl.py（冻结 tag v0.1.9-20261102，逐字档）",
        c3,
    )
    return {"frag-c1-code.md": p1, "frag-c2-code.md": p2, "frag-c3-code.md": p3}


# ---------------------------------------------------------------- 实测段(段③)

TENANT_KEY = "ch19-drill"


def recreate_db():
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
        # entities server_default 用 uuid_generate_v4(), 该函数来自 uuid-ossp; pgcrypto 一并补上兜底
        conn.execute(text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"'))
        conn.execute(text('CREATE EXTENSION IF NOT EXISTS "pgcrypto"'))
    entities.Base.metadata.create_all(engine)


def db_pair(conn, member_id):
    # 两表即时值直查 DB, 绕开任何 Session 身份映射缓存
    m = conn.execute(text("SELECT status FROM tenant_member WHERE id=:i"), {"i": member_id}).scalar_one()
    u = conn.execute(
        text("SELECT u.status FROM sys_user u JOIN tenant_member t ON t.user_id=u.id WHERE t.id=:i"),
        {"i": member_id},
    ).scalar_one()
    return {"tenant_member.status": m, "sys_user.status": u}


def seed(session):
    # 1 租户+1 用户+1 成员(status=1)+2 角色; 必填列最小合法值
    client = entities.OauthClient(
        client_id="web-client",
        client_secret="ch19-drill-secret",
        client_name="ch19实验客户端",
        grant_types="authorization_code,refresh_token",
        redirect_uris="http://localhost/callback",
    )
    tenant = entities.Tenant(tenant_key=TENANT_KEY, name="ch19 并发实验租户")
    session.add_all([client, tenant])
    session.flush()
    user = entities.SysUser(username="u001", password="x", email="u001@example.com")
    session.add(user)
    session.flush()
    member = entities.TenantMember(
        tenant_id=tenant.id, user_id=user.id, member_name="u001", status=1
    )
    roles = [
        entities.SysRole(tenant_id=tenant.id, client_id=client.client_id, role_code=code, role_name=name)
        for code, name in (("admin", "管理员"), ("operator", "操作员"))
    ]
    session.add_all([member] + roles)
    session.commit()
    return member.id


def route_a_round(engine, member_id, rnd):
    # 无锁复现: 两会话各持旧读, 后写者静默覆盖前写者; 逐发记录写前读值/写后 DB 两表即时值/异常
    steps = []
    with Session(engine) as sa, Session(engine) as sb:
        m_a = sa.execute(select(entities.TenantMember).where(entities.TenantMember.id == member_id)).scalar_one()
        u_a = sa.execute(
            select(entities.SysUser).where(entities.SysUser.id == m_a.user_id)
        ).scalar_one()
        steps.append({"step": 1, "actor": "A", "session": "sa", "action": "读成员行+用户行",
                      "read_before": {"tenant_member.status": m_a.status, "sys_user.status": u_a.status},
                      "db_after": None, "exception": None})

        m_b = sb.execute(select(entities.TenantMember).where(entities.TenantMember.id == member_id)).scalar_one()
        u_b = sb.execute(
            select(entities.SysUser).where(entities.SysUser.id == m_b.user_id)
        ).scalar_one()
        steps.append({"step": 2, "actor": "B", "session": "sb", "action": "读同一成员行+用户行",
                      "read_before": {"tenant_member.status": m_b.status, "sys_user.status": u_b.status},
                      "db_after": None, "exception": None})

        # A 停用(3): 双写 member+user 后一次 commit——与冻结基线实码 330-346 行同形态
        m_a.status, u_a.status = 3, 3
        try:
            sa.commit()
            db_after = None
            with engine.connect() as conn:
                db_after = db_pair(conn, member_id)
            steps.append({"step": 3, "actor": "A", "session": "sa", "action": "写 status=3 双写+commit",
                          "read_before": {"tenant_member.status": 1, "sys_user.status": 1},
                          "db_after": db_after, "exception": None})
        except Exception as e:  # noqa: BLE001 — 冲突注入实验: 任何异常按类型如实留档
            steps.append({"step": 3, "actor": "A", "session": "sa", "action": "写 status=3 双写+commit",
                          "read_before": {"tenant_member.status": 1, "sys_user.status": 1},
                          "db_after": None, "exception": type(e).__name__})

        # B 仍持旧读(1), 写 invited(2) 并 commit——无版本字段无并发信号
        m_b.status, u_b.status = 2, 2
        try:
            sb.commit()
            db_after = None
            with engine.connect() as conn:
                db_after = db_pair(conn, member_id)
            steps.append({"step": 4, "actor": "B", "session": "sb", "action": "写 status=2 双写+commit(持旧读)",
                          "read_before": {"tenant_member.status": 1, "sys_user.status": 1},
                          "db_after": db_after, "exception": None})
        except Exception as e:  # noqa: BLE001
            steps.append({"step": 4, "actor": "B", "session": "sb", "action": "写 status=2 双写+commit(持旧读)",
                          "read_before": {"tenant_member.status": 1, "sys_user.status": 1},
                          "db_after": None, "exception": type(e).__name__})

    with engine.connect() as conn:
        final = db_pair(conn, member_id)
    steps.append({"step": 5, "actor": "-", "session": "fresh", "action": "终读(新连接直查 DB)",
                  "read_before": None, "db_after": final, "exception": None})
    return {"round": rnd, "route": "A_lockfree", "steps": steps, "final_status": final["tenant_member.status"]}


def create_member_lock(engine):
    # 乐观锁对照表: 本章实验件, 只建在本实验库, 不碰仓 schema
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE member_lock ("
            "id uuid PRIMARY KEY, status int NOT NULL, version int NOT NULL)"
        ))
        conn.execute(text(
            "INSERT INTO member_lock (id, status, version) "
            "VALUES (gen_random_uuid(), 1, 0)"
        ))


def reset_lock_row(conn, lock_id):
    conn.execute(
        text("UPDATE member_lock SET status=1, version=0 WHERE id=:i"), {"i": lock_id}
    )


def lock_read(conn, lock_id):
    row = conn.execute(
        text("SELECT status, version FROM member_lock WHERE id=:i"), {"i": lock_id}
    ).fetchone()
    return {"status": row[0], "version": row[1]}


def lock_update(conn, lock_id, new_status, expected_version):
    # 条件更新: WHERE 带期望 version, rowcount=0 即冲突显式暴露——乐观锁核心
    res = conn.execute(
        text("UPDATE member_lock SET status=:s, version=version+1 "
             "WHERE id=:i AND version=:v"),
        {"s": new_status, "i": lock_id, "v": expected_version},
    )
    return res.rowcount


def route_b_round(engine, lock_id, rnd):
    # 乐观锁对照: 读(version) → 条件更新判冲突 → 冲突方重读新 version → 重试成功
    steps = []
    with engine.connect() as conn:
        reset_lock_row(conn, lock_id)
        conn.commit()

    with engine.connect() as sa, engine.connect() as sb:
        a_read = lock_read(sa, lock_id)
        sa.commit()
        steps.append({"step": 1, "actor": "A", "attempt": 1, "action": "读(status,version)",
                      "read": a_read, "expected_version": a_read["version"],
                      "rowcount": None, "db_after": None, "exception": None})

        b_read = lock_read(sb, lock_id)
        sb.commit()
        steps.append({"step": 2, "actor": "B", "attempt": 1, "action": "读(status,version)",
                      "read": b_read, "expected_version": b_read["version"],
                      "rowcount": None, "db_after": None, "exception": None})

        # A 停用(3)按 version=0 条件更新
        rc = lock_update(sa, lock_id, 3, a_read["version"])
        sa.commit()
        a_after = lock_read(sa, lock_id)
        sa.commit()
        steps.append({"step": 3, "actor": "A", "attempt": 1, "action": "条件更新 status=3 WHERE version=0",
                      "read": a_read, "expected_version": a_read["version"],
                      "rowcount": rc, "db_after": a_after, "exception": None})

        # B 仍按 version=0 条件更新 → rowcount=0 冲突显式暴露
        rc_b = lock_update(sb, lock_id, 2, b_read["version"])
        sb.commit()
        steps.append({"step": 4, "actor": "B", "attempt": 1, "action": "条件更新 status=2 WHERE version=0",
                      "read": b_read, "expected_version": b_read["version"],
                      "rowcount": rc_b, "conflict": rc_b == 0, "db_after": None, "exception": None})

        # B 重读拿新 version, 按新 version 重试
        b_read2 = lock_read(sb, lock_id)
        sb.commit()
        rc_b2 = lock_update(sb, lock_id, 2, b_read2["version"])
        sb.commit()
        b_after = lock_read(sb, lock_id)
        sb.commit()
        steps.append({"step": 5, "actor": "B", "attempt": 2, "action": f"重读(status={b_read2['status']},version={b_read2['version']})后按新 version 重试 status=2",
                      "read": b_read2, "expected_version": b_read2["version"],
                      "rowcount": rc_b2, "db_after": b_after, "exception": None})

    with engine.connect() as conn:
        final = lock_read(conn, lock_id)
    steps.append({"step": 6, "actor": "-", "attempt": None, "action": "终读(新连接直查 DB)",
                  "read": None, "expected_version": None, "rowcount": None,
                  "db_after": final, "exception": None})
    return {"round": rnd, "route": "B_optimistic_lock", "steps": steps,
            "final_status": final["status"], "final_version": final["version"]}


def git(args):
    return subprocess.run(
        ["git", "-C", SAAS_CHECKOUT] + args,
        capture_output=True, encoding="utf-8", errors="replace",
    ).stdout.strip()


def main():
    started = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())
    status_at_start = git(["status", "--porcelain"])
    assert status_at_start == "", f"开工前 checkout 必须干净, 实得: {status_at_start!r}"
    head = git(["rev-parse", "HEAD"])
    tag = git(["describe", "--tags", "--exact-match"])
    assert tag == SAAS_TAG, f"tag 应为 {SAAS_TAG}, 实得 {tag}"

    # 段①段②: 源码走读(纯只读, 在建库前完成) + c1-c3 逐字切片出 frag
    walks = walk_section()
    frag_paths = write_verbatim_frags()

    recreate_db()
    engine = sqlalchemy.create_engine(DB_URL_RUNTIME)
    recreate_schema(engine)

    with Session(engine) as session:
        member_id = seed(session)
    create_member_lock(engine)

    with engine.connect() as conn:
        lock_id = conn.execute(text("SELECT id FROM member_lock LIMIT 1")).scalar_one()
        pg_version = conn.exec_driver_sql("SELECT version()").scalar()

    # 路线 A: 3 轮, 每轮先把两表复位 status=1 再交错
    route_a_rounds = []
    for rnd in range(1, 4):
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE tenant_member SET status=1 WHERE id=:i"), {"i": member_id}
            )
            conn.execute(text(
                "UPDATE sys_user SET status=1 WHERE id="
                "(SELECT user_id FROM tenant_member WHERE id=:i)"), {"i": member_id}
            )
        route_a_rounds.append(route_a_round(engine, member_id, rnd))

    # 路线 B: 3 轮, 每轮行内复位 status=1/version=0
    route_b_rounds = []
    for rnd in range(1, 4):
        route_b_rounds.append(route_b_round(engine, lock_id, rnd))

    # 一致性声明: 3 轮读数逐位相等才算确定性成立
    def rounds_equal(rs):
        # 剔除 round 序号后逐位比较: 序号本身必不同, 读数须全等
        def canon(r):
            r = dict(r); r.pop("round", None)
            return json.dumps(r, ensure_ascii=False, sort_keys=True)
        base = canon(rs[0])
        return all(canon(r) == base for r in rs[1:])

    a_consistent = rounds_equal(route_a_rounds)
    b_consistent = rounds_equal(route_b_rounds)
    # 语义断言: A 每轮终值=2(A 的 3 被 B 静默覆盖); B 第 4 步 rowcount=0 冲突暴露, 终态 status=2/version=2
    a_semantics = all(
        r["final_status"] == 2
        and r["steps"][3]["db_after"] == {"tenant_member.status": 2, "sys_user.status": 2}
        and all(s["exception"] is None for s in r["steps"])
        for r in route_a_rounds
    )
    b_semantics = all(
        r["steps"][3]["rowcount"] == 0
        and r["final_status"] == 2 and r["final_version"] == 2
        and all(s["exception"] is None for s in r["steps"])
        for r in route_b_rounds
    )

    git_final_status = git(["status", "--porcelain"])

    receipt = {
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
            "db_note": "实验库 ch19_txn_drill 每次 DROP/CREATE 重建, 留库不入仓",
        },
        "walk": {
            "sections": walks,
            "assert_all_pass": all(w["assert_pass"] for w in walks),
            "note": "行号切片+关键子串断言防漂移; assemble.py 第 3 行 docstring 含 ADR 词面, 不在本章切片范围内",
        },
        "seed": {
            "rows_note": "oauth_client 1 / tenant 1 / sys_user 1 / tenant_member 1(status=1) / sys_role 2",
            "member_id": str(member_id),
            "member_lock_row": {"id": str(lock_id), "status": 1, "version": 0},
        },
        "route_a_rounds": route_a_rounds,
        "route_b_rounds": route_b_rounds,
        "consistency": {
            "route_a_rounds_identical": a_consistent,
            "route_b_rounds_identical": b_consistent,
            "route_a_semantics_pass": a_semantics,
            "route_b_semantics_pass": b_semantics,
        },
        "comparison_conclusion": (
            "路线A无锁复现: A/B 两会话各持旧读 status=1, A 写 3 提交后 B 仍按旧读写 2 提交, "
            "DB 终值 2/2, A 的停用被静默覆盖, 全程零异常零状态码信号——冻结基线实码形态"
            "(members_impl.py 330-346 双写+一次 commit, entities 无版本字段)如实呈现。"
            "路线B乐观锁对照: 条件更新 WHERE version=期望值, 冲突方 rowcount=0 显式暴露, "
            "重读新 version 后重试成功, 终态 status=2/version=2。"
            "乐观锁面为本章实验副本实现, 非冻结基线在档——冻结基线 entities 无版本字段, 如实申报。"
        ),
        "frag_files": {
            "verbatim_from_checkout": frag_paths,
            "handwritten": {
                "frag-c4-code.md": os.path.join(FRAGS_DIR, "frag-c4-code.md"),
                "frag-c5-code.md": os.path.join(FRAGS_DIR, "frag-c5-code.md"),
            },
        },
        "git_final_status": git_final_status,
    }
    with open(os.path.join(RECEIPT_DIR, "ch19-concurrency-bench.json"), "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=2)

    print(json.dumps({
        "walk_assert_all_pass": receipt["walk"]["assert_all_pass"],
        "route_a_finals": [r["final_status"] for r in route_a_rounds],
        "route_b_finals": [(r["final_status"], r["final_version"]) for r in route_b_rounds],
        "route_b_conflict_rowcounts": [r["steps"][3]["rowcount"] for r in route_b_rounds],
        "consistency": receipt["consistency"],
        "git_final_status": git_final_status,
    }, ensure_ascii=False, indent=1))
    engine.dispose()


if __name__ == "__main__":
    main()
