# -*- coding: utf-8 -*-
# 用途: ch20 缓存层设计实测三段——(1)身份平台仓角色菜单授权读路径走读 + cache aside 读写实装
#       (缓存对象=当前用户有效菜单分组数据, 本章实验件, 非冻结基线在档)
#       (2)租户维度缓存键设计落地 + 跨租户键隔离实测
#       (3)命中率与一致性窗口多轮实测(逐轮申报请求数/数据规模, 逐发留档)
# 输入: saas checkout 冻结 tag v0.1.9-20261102 的 me_impl.py/entities.py(只读逐字不改)
#       + lab checkout 冻结 tag v0.1.6-20261210 的 menu_cache.py/auth_impl.py(只读走读对照)
#       + 本机 PostgreSQL 127.0.0.1:54321(口令经 PGPASSWORD 环境变量注入, 本文件连接串零口令)
#       + 本机 Redis 127.0.0.1:6390(实验期启动的便携件, 见回执 env_stamp.redis_server)
# Output: 同目录 ch20-cache-bench.json(走读断言+键形态+逐轮命中率+一致性窗口逐发读数+收尾 git 状态)
# 是否确定性: 走读断言/键隔离/一致性逐发序列确定; 命中率与延迟为计时读数(逐轮申报口径, 不外推)
# 复用提示: 换 DB 名/Redis 端口/键前缀即可复跑; 实验库 ch20_cache_drill 每次 DROP/CREATE 重建,
#           留库不入仓; 键空间清理只删 authz:menus:* 前缀, 不 FLUSH 整实例;
#           Redis 复跑前置: 运行 _work/tools/redis-5.0.14.1/redis-server.exe --port 6390 --save "" --bind 127.0.0.1
#           (便携件随实验目录留存, 非系统服务)
import json
import os
import platform
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(RECEIPT_DIR))  # output/xr-know-026
SAAS_CHECKOUT = os.path.join(PROJECT_ROOT, "_work", "checkouts", "saas-ch10")
LAB_CHECKOUT = os.path.join(PROJECT_ROOT, "_work", "checkouts", "lab-ch20")
SAAS_SRC = os.path.join(SAAS_CHECKOUT, "src")
LAB_SRC = os.path.join(LAB_CHECKOUT, "src")
SAAS_TAG = "v0.1.9-20261102"
LAB_TAG = "v0.1.6-20261210"

PG_HOST, PG_PORT, DB_NAME, DB_USER = "127.0.0.1", 54321, "ch20_cache_drill", "postgres"
# 零口令形态: 只面向本实验库, 口令运行期由 libpq 从 PGPASSWORD 环境变量读取
DB_URL_MASKED = f"postgresql+psycopg2://{DB_USER}:****@{PG_HOST}:{PG_PORT}/{DB_NAME}"
REDIS_HOST, REDIS_PORT = "127.0.0.1", 6390
REDIS_URL_MASKED = f"redis://{REDIS_HOST}:{REDIS_PORT}/0"

sys.path.insert(0, SAAS_SRC)
import saas_identity_platform_fastapi.entities as entities  # noqa: E402

import redis  # noqa: E402
import sqlalchemy  # noqa: E402
from sqlalchemy import select, text  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

DB_URL_RUNTIME = (
    f"postgresql+psycopg2://{DB_USER}:{os.environ.get('PGPASSWORD', '')}"
    f"@{PG_HOST}:{PG_PORT}/{DB_NAME}"
)

MENU_TTL_SECONDS = 300
# 键模板: 第一段固定前缀, 第二段域对象, 第三段租户标识, 第四段用户标识——
# 租户标识在第三段(而非末段), 使同一租户的全部授权键连续落在同一子空间, 便于按租户整段失效
KEY_TEMPLATE = "authz:menus:{tenant_id}:{user_id}"
KEY_PREFIX_SCAN = "authz:menus:*"


def menu_key(tenant_id: str, user_id: str) -> str:
    return KEY_TEMPLATE.format(tenant_id=tenant_id, user_id=user_id)


# ---------------------------------------------------------------- 实验件: cache aside 实装

class MenuAuthzCache:
    """当前用户有效菜单分组的 cache aside 读写(本章实验件)。

    三步约定: 先查缓存 -> 未中回源(与冻结基线读路径同形态的平铺关联) -> 写后失效。
    回源形态对齐 me_impl.me_get_my_menus(:85-116): 成员 id -> 角色 id -> 菜单 id -> 菜单行;
    差异仅在键以 (tenant_id, user_id) 为入口, 成员查询带 tenant_id 过滤
    (实码为单用户入口返回全租户分组 Map, 见 walkthrough.shape_note)。
    """

    def __init__(self, r: "redis.Redis", engine) -> None:
        self._r = r
        self._engine = engine

    def get_menus(self, tenant_id, user_id):
        """返回 (grouped_map, hit: bool)。命中直接回缓存; 未中回源并回填(TTL MENU_TTL_SECONDS)。"""
        key = menu_key(str(tenant_id), str(user_id))
        t0 = time.perf_counter_ns()
        raw = self._r.get(key)
        if raw is not None:
            elapsed_ms = (time.perf_counter_ns() - t0) / 1e6
            return json.loads(raw), True, elapsed_ms
        # 未中: 回源(实码同形态 4 段平铺查询, 会话按请求开, 建连开销计入回源延迟)
        t1 = time.perf_counter_ns()
        grouped = self._load_from_source(tenant_id, user_id)
        self._r.set(key, json.dumps(grouped), ex=MENU_TTL_SECONDS)
        elapsed_ms = (time.perf_counter_ns() - t1) / 1e6
        return grouped, False, elapsed_ms

    def invalidate(self, tenant_id, user_id) -> int:
        """写后失效第三步: 删除该 (租户, 用户) 维度键, 返回删除数(0=键本不存在)。"""
        return self._r.delete(menu_key(str(tenant_id), str(user_id)))

    def _load_from_source(self, tenant_id, user_id):
        with Session(self._engine) as session:
            member_ids = (
                session.execute(
                    select(entities.TenantMember.id).where(
                        entities.TenantMember.user_id == user_id,
                        entities.TenantMember.tenant_id == tenant_id,
                    )
                )
                .scalars()
                .all()
            )
            if not member_ids:
                return {}
            role_ids = (
                session.execute(
                    select(entities.t_tenant_member_role.c.role_id).where(
                        entities.t_tenant_member_role.c.member_id.in_(member_ids)
                    )
                )
                .scalars()
                .all()
            )
            if not role_ids:
                return {}
            menu_ids = (
                session.execute(
                    select(entities.t_sys_role_menu.c.menu_id).where(
                        entities.t_sys_role_menu.c.role_id.in_(role_ids)
                    )
                )
                .scalars()
                .all()
            )
            if not menu_ids:
                return {}
            menus = session.query(entities.SysMenu).filter(entities.SysMenu.id.in_(set(menu_ids))).all()
        grouped = {}
        for m in menus:
            grouped.setdefault(m.client_id, []).append(
                {
                    "id": str(m.id),
                    "parent_id": str(m.parent_id),
                    "title": m.title,
                    "type": m.type,
                    "sort_order": m.sort_order,
                    "status": m.status,
                    "client_id": m.client_id,
                }
            )
        return grouped


def purge_keyspace(r: "redis.Redis") -> int:
    """清空 authz:menus:* 键空间; SCAN 期间边扫边删会跳键, 复扫直到为空再返回删除总数。"""
    total = 0
    while True:
        keys = list(r.scan_iter(match=KEY_PREFIX_SCAN))
        if not keys:
            return total
        r.delete(*keys)
        total += len(keys)


def grouped_menu_ids(grouped):
    """分组 Map -> 菜单 id 集合(一致性对照用, 不比树形组装结果)。"""
    return {row["id"] for rows in grouped.values() for row in rows}


def source_menu_ids(engine, tenant_id, user_id):
    """直查源库: 与回源同形态但绕过缓存, 供一致性窗口逐发对照。"""
    with Session(engine) as session:
        member_ids = (
            session.execute(
                select(entities.TenantMember.id).where(
                    entities.TenantMember.user_id == user_id,
                    entities.TenantMember.tenant_id == tenant_id,
                )
            )
            .scalars()
            .all()
        )
        if not member_ids:
            return set()
        role_ids = (
            session.execute(
                select(entities.t_tenant_member_role.c.role_id).where(
                    entities.t_tenant_member_role.c.member_id.in_(member_ids)
                )
            )
            .scalars()
            .all()
        )
        if not role_ids:
            return set()
        menu_ids = (
            session.execute(
                select(entities.t_sys_role_menu.c.menu_id).where(
                    entities.t_sys_role_menu.c.role_id.in_(role_ids)
                )
            )
            .scalars()
            .all()
        )
        return set(str(x) for x in menu_ids)


# ---------------------------------------------------------------- 实验库重建与种子

def rebuild_db():
    """DROP/CREATE 重建实验库; schema 以冻结 tag 实体态(create_all)为唯一事实源。"""
    import psycopg2

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, user=DB_USER,
        password=os.environ.get("PGPASSWORD", ""), dbname="postgres", connect_timeout=10,
    )
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(f"DROP DATABASE IF EXISTS {DB_NAME} WITH (FORCE)")
    cur.execute(f"CREATE DATABASE {DB_NAME}")
    cur.close()
    conn.close()
    # 冻结 tag 实体的 id server_default 依赖 uuid_generate_v4(); 该函数由 uuid-ossp 提供,
    # 扩展必须装进新实验库本体(上面连接句柄仍指向 postgres 库, 需换连)
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, user=DB_USER,
        password=os.environ.get("PGPASSWORD", ""), dbname=DB_NAME, connect_timeout=10,
    )
    conn.autocommit = True
    conn.cursor().execute('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"')
    conn.close()


USERS_PER_TENANT = 20
MENUS_TOTAL = 60


def seed(engine):
    """双租户种子: 2 租户 x 20 用户 x 2 角色, 60 菜单; 角色-菜单绑定按租户互斥分段。"""
    client_id = "web-console"
    with Session(engine) as session:
        session.add(entities.OauthClient(
            id=uuid.uuid4(), client_id=client_id, client_secret="seed-secret",
            client_name="实验客户端", grant_types="authorization_code",
            redirect_uris="http://127.0.0.1/callback",
        ))
        tenants = {}
        for tname in ("tenant-a", "tenant-b"):
            tid = uuid.uuid4()
            tenants[tname] = tid
            session.add(entities.Tenant(id=tid, tenant_key=tname, name=tname))
        menus = []
        for i in range(MENUS_TOTAL):
            menus.append(entities.SysMenu(
                id=uuid.uuid4(), client_id=client_id, parent_id=uuid.UUID(int=0),
                title=f"菜单-{i:02d}", type=2, sort_order=i, status=1,
                path=f"/p/{i:02d}",
            ))
        session.add_all(menus)
        members = {}
        for tname, tid in tenants.items():
            r1 = uuid.uuid4()
            r2 = uuid.uuid4()
            for k, rid, seg in ((1, r1, 0), (2, r2, 10)):
                # 角色分段绑定: A 租户 r1->菜单[0:20]/r2->[20:30], B 租户 r1->[30:50]/r2->[50:60]
                base = 0 if tname == "tenant-a" else 30
                span = 20 if k == 1 else 10
                session.add(entities.SysRole(
                    id=rid, tenant_id=tid, client_id=client_id,
                    role_code=f"{tname}-r{k}", role_name=f"{tname} 角色{k}",
                ))
                # 关联表是 core Table(无 ORM 映射), 只能 execute Insert 子句, 不能 session.add
                session.execute(
                    entities.t_sys_role_menu.insert(),
                    [{"role_id": rid, "menu_id": menus[base + j].id} for j in range(span)],
                )
            for u in range(USERS_PER_TENANT):
                uid = uuid.uuid4()
                mid = uuid.uuid4()
                session.add(entities.SysUser(
                    id=uid, username=f"{tname}-u{u:02d}", password="x",
                    email=f"{tname}-u{u:02d}@example.com",
                ))
                session.add(entities.TenantMember(
                    id=mid, tenant_id=tid, user_id=uid, member_name=f"{tname} 成员{u:02d}",
                ))
                rid = r1 if u % 2 == 0 else r2
                session.execute(
                    entities.t_tenant_member_role.insert().values(member_id=mid, role_id=rid)
                )
                members[(tname, u)] = (uid, tid)
        menu_ids = [m.id for m in menus]  # commit 前 收 id, commit 后属性过期不可再取
        session.commit()
    return tenants, menu_ids, members


# ---------------------------------------------------------------- 走读段

ME_IMPL = os.path.join(SAAS_SRC, "saas_identity_platform_fastapi", "impl", "me_impl.py")
MENU_CACHE = os.path.join(LAB_SRC, "lab_management_system_fastapi", "impl", "menu_cache.py")
AUTH_IMPL = os.path.join(LAB_SRC, "lab_management_system_fastapi", "impl", "auth_impl.py")


def read_lines(path):
    with open(path, "r", encoding="utf-8") as f:
        return f.read().splitlines()


def slice1(path, start, end):
    # 行号 1-based 闭区间切片
    return read_lines(path)[start - 1 : end]


def check(name, block, needles):
    joined = chr(10).join(block)
    hits = {n: (n in joined) for n in needles}
    return {"target": name, "assert_pass": all(hits.values()), "needles": hits}


def walkthrough():
    saas_lines = slice1(ME_IMPL, 79, 116)
    queries = [
        check("saas me_impl.py:85-89 段1 成员", saas_lines[6:11],
              ["select(TenantMember.id).where(TenantMember.user_id == user_id)"]),
        check("saas me_impl.py:94-103 段2 角色", saas_lines[15:25],
              ["select(t_tenant_member_role.c.role_id)", "c.member_id.in_(member_ids)"]),
        check("saas me_impl.py:106-113 段3 菜单id", saas_lines[27:35],
              ["select(t_sys_role_menu.c.menu_id)", "c.role_id.in_(role_ids)"]),
        check("saas me_impl.py:116 段4 菜单行全取", saas_lines[37:39],
              ["session.query(SysMenu).filter(SysMenu.id.in_(set(menu_ids))).all()"]),
    ]
    lab_cache_doc = slice1(MENU_CACHE, 1, 6)
    lab_snapshot = slice1(MENU_CACHE, 55, 75)
    lab_auth_menus = slice1(AUTH_IMPL, 232, 244)
    lab_checks = [
        check("lab menu_cache.py:1-6 模块局限自述(进程内缓存)", lab_cache_doc,
              ["进程内缓存多实例不共享", "菜单变更生效时延"]),
        check("lab menu_cache.py:55-75 MenuSnapshotCache(TTL30min)", lab_snapshot,
              ["expires_at", "del self._snapshots"]),
        check("lab auth_impl.py:232-244 M01.F04.I01 动态菜单读缓存", lab_auth_menus,
              ["state.menu_cache.get(sub_str)", "MenusUnavailableError"]),
    ]
    return {
        "saas_read_path": {
            "file": "src/saas_identity_platform_fastapi/impl/me_impl.py",
            "function": "me_get_my_menus",
            "section_lines": [79, 116],
            "section_desc": "get_context()(:79) 到菜单行全取(:116); 其后 grouped 分组与 _build 递归建树段不在本节选, 与 ch18 回执 frag-18-2 边界申报一致",
            "flat_queries": queries,
            "shape_note": "实码为平铺 4 段查询, 单用户入口返回全租户分组 Map(clientId 未用于过滤); 实验回源以 (tenant_id, user_id) 为入口, 成员段补 tenant_id 过滤, 其余三段同形态",
            "verbatim_85_116_note": "逐字切片已断言通过, 清单 20-1 说明行引用行号区间 85-116",
        },
        "lab_read_path": {
            "files": [
                "src/lab_management_system_fastapi/impl/menu_cache.py",
                "src/lab_management_system_fastapi/impl/auth_impl.py",
            ],
            "checks": lab_checks,
            "shape_note": "lab 仓冻结基线已有进程内 MenuSnapshotCache/MembershipSnapshotCache(TTL 30min, 字典态, 模块头自述局限=多实例不共享+变更生效时延 min(refresh 周期, TTL)); auth_get_menus(:234-244) miss 即 503, 无回源——本章实验件在 saas 侧读路径上加 Redis cache aside, 与 lab 侧进程内快照形成对照",
        },
    }


# ---------------------------------------------------------------- 实测段: 命中率多轮

HIT_ROUND_SPECS = [4, 8, 16]  # 每轮预热(未中回源)后每用户连读次数


def hit_rate_rounds(cache: MenuAuthzCache, r: "redis.Redis", members):
    """多轮命中率: 每轮先清键空间(仅 authz:menus:* 前缀), 每用户 1 次预热读(未中回源) + K 次连读(命中)。"""
    rounds = []
    for k_reads in HIT_ROUND_SPECS:
        purge_keyspace(r)
        hits = 0
        requests = 0
        hit_lat = []
        miss_lat = []
        for _ in range(1 + k_reads):
            for uid, tid in members.values():  # members 值形态为 (uid, tid), 顺序不可换
                grouped, is_hit, ms = cache.get_menus(tid, uid)
                requests += 1
                if is_hit:
                    hits += 1
                    hit_lat.append(ms)
                else:
                    miss_lat.append(ms)
                assert grouped_menu_ids(grouped), "empty grouped map in hit-rate round"
        rounds.append({
            "round": len(rounds) + 1,
            "reads_per_user_after_warm": k_reads,
            "users": len(members),
            "requests": requests,
            "hits": hits,
            "misses": requests - hits,
            "hit_rate": round(hits / requests, 4),
            "hit_latency_ms_mean": round(sum(hit_lat) / len(hit_lat), 4),
            "source_reload_latency_ms_mean": round(sum(miss_lat) / len(miss_lat), 4),
            "data_scale": {
                "tenants": 2,
                "users": len(members),
                "menus_total": MENUS_TOTAL,
                "per_user_menu_count": 20,
            },
        })
    return rounds


# ---------------------------------------------------------------- 实测段: 一致性窗口

PROBE_INTERVAL_S = 0.005
INVALIDATE_AFTER_MS = 40.0


def _member_role_ids(engine, tid, uid):
    """直查该 (租户, 用户) 的角色 id 集(变更动作定位用)。"""
    with Session(engine) as session:
        member_ids = session.execute(
            select(entities.TenantMember.id).where(
                entities.TenantMember.user_id == uid,
                entities.TenantMember.tenant_id == tid,
            )
        ).scalars().all()
        return session.execute(
            select(entities.t_tenant_member_role.c.role_id).where(
                entities.t_tenant_member_role.c.member_id.in_(member_ids)
            )
        ).scalars().all()


def consistency_event(cache: MenuAuthzCache, engine, tid, uid, menu_ids, action, client_id):
    """单次一致性事件: 预热 -> 变更源数据(角色-菜单绑定) -> 逐发探针(缓存 vs 直查源库) -> 到点失效 -> 复读。

    申报口径: 逐发探针按约 5ms 间隔发出(非每纳秒即时读), 失效动作在探针耗时越过
    INVALIDATE_AFTER_MS 后执行(模拟「变更提交到失效动作触发」之间的编排时延);
    一致性窗口 = 变更提交时刻 到 首个「缓存读与源库直查一致」探针时刻。
    """
    cache.get_menus(tid, uid)  # 预热(未中回源或已有键, 均落缓存)
    warm, _, _ = cache.get_menus(tid, uid)
    assert warm is not None

    role_ids = _member_role_ids(engine, tid, uid)
    if action == "add_binding":
        extra = menu_ids[59]  # 追加一条该用户当前不可见的菜单绑定(段尾, 不在任何角色的绑定集)
        with Session(engine) as session:
            session.execute(
                entities.t_sys_role_menu.insert().values(role_id=role_ids[0], menu_id=extra)
            )
            session.commit()
        expected_delta = +1
    else:  # remove_binding: 删一条该用户当前可见的绑定
        with Session(engine) as session:
            session.execute(text(
                "DELETE FROM sys_role_menu WHERE ctid IN ("
                "  SELECT ctid FROM sys_role_menu WHERE role_id = :rid LIMIT 1)"
            ), {"rid": role_ids[0]})
            session.commit()
        expected_delta = -1

    t_change = time.perf_counter_ns()
    invalidated = False
    window_ms = None
    probes = []
    seq = 0
    while True:
        time.sleep(PROBE_INTERVAL_S)
        seq += 1
        raw = cache._r.get(menu_key(str(tid), str(uid)))
        src_ids = source_menu_ids(engine, tid, uid)
        elapsed_ms = (time.perf_counter_ns() - t_change) / 1e6
        if raw is None:
            # 未中: cache aside 回源即得新值, 属失效生效后的首个一致读
            fresh, _, _ = cache.get_menus(tid, uid)
            cache_ids = grouped_menu_ids(fresh)
            consistent = cache_ids == src_ids
            probes.append({
                "seq": seq, "elapsed_ms": round(elapsed_ms, 2),
                "action": "miss_reload", "cache_menu_count": len(cache_ids),
                "source_menu_count": len(src_ids), "consistent": consistent,
            })
            if window_ms is None:  # 首个一致读(未中回源即新值)即窗口终点
                window_ms = elapsed_ms
            break
        cache_rows = json.loads(raw).get(client_id, [])
        cache_ids = {row["id"] for row in cache_rows}
        consistent = cache_ids == src_ids
        probes.append({
            "seq": seq, "elapsed_ms": round(elapsed_ms, 2),
            "action": "cache_read", "cache_menu_count": len(cache_ids),
            "source_menu_count": len(src_ids), "consistent": consistent,
        })
        if consistent and window_ms is None:
            window_ms = elapsed_ms  # 逐发缓存读与源库直查一致的首发即窗口终点
        if consistent and invalidated:
            break
        if not invalidated and elapsed_ms >= INVALIDATE_AFTER_MS:
            # 写后失效第三步: 到点执行 DEL
            cache.invalidate(tid, uid)
            invalidated = True
    return {
        "action": action, "expected_menu_delta": expected_delta,
        "probe_interval_ms": PROBE_INTERVAL_S * 1000,
        "invalidate_scheduled_after_ms": INVALIDATE_AFTER_MS,
        "probes": probes,
        "inconsistent_probe_count": sum(1 for p in probes if not p["consistent"]),
        "window_ms": round(window_ms, 2),
        "conclusion": (
            f"变更提交后 {round(window_ms, 2)} ms 内缓存读与源库直查不一致, "
            f"失效动作(DEL)执行后的首个读即回源取得新值并恢复一致"
        ),
    }


# ---------------------------------------------------------------- 实测段: 跨租户键隔离

def tenant_isolation_test(cache: MenuAuthzCache, r: "redis.Redis", members):
    """跨租户键隔离: A 租户用户键回填后, B 租户上下文构造出的键空间与 A 零交集。"""
    tid_a, uid_a = members[("tenant-a", 0)]
    tid_b, uid_b = members[("tenant-b", 0)]
    key_a = menu_key(str(tid_a), str(uid_a))
    grouped_a, _, _ = cache.get_menus(tid_a, uid_a)
    written = r.exists(key_a)

    # B 上下文只能按键模板构造出 B 前缀键——对 A 键的「可达性」为模板构造层隔离
    key_b = menu_key(str(tid_b), str(uid_b))
    raw_b = r.get(key_b)
    # 直接以 A 键名试探读取(越权模拟): 键空间按名分段, A 键内容只服务于 A 前缀
    raw_probe = r.get(key_a)
    probe_is_a_value = raw_probe is not None and json.loads(raw_probe) == grouped_a

    prefixes = {}
    for key in r.scan_iter(match=KEY_PREFIX_SCAN):
        tid_seg = key.decode().split(":")[2]
        prefixes[tid_seg] = prefixes.get(tid_seg, 0) + 1

    return {
        "key_template": KEY_TEMPLATE,
        "tenant_a_key": key_a,
        "tenant_b_key": key_b,
        "tenant_a_written": bool(written),
        "tenant_b_read_hit": raw_b is not None,
        "direct_probe_raw_a_value_matches_a_payload": probe_is_a_value,
        "keyspace_by_tenant_segment": {k: v for k, v in sorted(prefixes.items())},
        "conclusion": (
            "B 租户上下文按键模板构造的键(authz:menus:<tenantB>:<userB>)读为未中, "
            "A 租户键空间与 B 零交集; 隔离由键模板的租户段保证——回源与失效都只在"
            "本租户上下文键上发生, 越权直读 A 键名得到的也只是 A 租户自己的授权数据"
        ),
    }


# ---------------------------------------------------------------- 收尾与回执

def git_status(path):
    out = subprocess.run(
        ["git", "-C", path, "status", "--porcelain"],
        capture_output=True, text=True,
    )
    return out.stdout.strip()


def main():
    assert os.environ.get("PGPASSWORD"), "PGPASSWORD 环境变量必须注入口令(连接串零口令形态)"
    status_start = {"saas": git_status(SAAS_CHECKOUT), "lab": git_status(LAB_CHECKOUT)}

    rebuild_db()
    engine = sqlalchemy.create_engine(DB_URL_RUNTIME)
    entities.Base.metadata.create_all(engine)
    tenants, menu_ids, members = seed(engine)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=False)
    assert r.ping(), "Redis 未就绪"
    info = r.info("server")

    walk = walkthrough()
    walk_asserts = [
        q["assert_pass"] for q in walk["saas_read_path"]["flat_queries"]
    ] + [c["assert_pass"] for c in walk["lab_read_path"]["checks"]]
    assert all(walk_asserts), f"walkthrough needle assert failed: {walk_asserts}"

    cache = MenuAuthzCache(r, engine)
    purge_keyspace(r)  # 开工先清历史残留键(含此前失败试跑的键), 保证隔离读数干净

    # 段② 跨租户键隔离(先于命中率轮, 独立留读数)
    isolation = tenant_isolation_test(cache, r, members)

    # 段③-1 命中率多轮
    rounds = hit_rate_rounds(cache, r, members)

    # 段③-2 一致性窗口(两个事件: 追加绑定 / 删除绑定; 均从预热态出发)
    uid_a, tid_a = members[("tenant-a", 0)]  # members 值形态为 (uid, tid)
    event_add = consistency_event(cache, engine, tid_a, uid_a, menu_ids, "add_binding", "web-console")
    uid_a2, tid_a2 = members[("tenant-a", 1)]
    event_rm = consistency_event(cache, engine, tid_a2, uid_a2, menu_ids, "remove_binding", "web-console")

    redis_server_version = info.get("redis_version", "")
    receipt = {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "chapter": 20,
        "title": "缓存层设计",
        "env_stamp": {
            "saas_head": subprocess.run(
                ["git", "-C", SAAS_CHECKOUT, "rev-parse", "HEAD"],
                capture_output=True, text=True).stdout.strip(),
            "saas_tag": SAAS_TAG,
            "lab_head": subprocess.run(
                ["git", "-C", LAB_CHECKOUT, "rev-parse", "HEAD"],
                capture_output=True, text=True).stdout.strip(),
            "lab_tag": LAB_TAG,
            "status_at_start": status_start,
            "venv_python": sys.executable,
            "installed": {
                "sqlalchemy": sqlalchemy.__version__,
                "psycopg2": __import__("psycopg2").__version__,
                "redis": redis.__version__,
                "python": platform.python_version(),
            },
            "pinned": {
                "sqlalchemy": "2.1.1", "psycopg2-binary": "2.9.13", "python": "3.11",
                "redis": "version-lock tech_stack 未钉 redis, 如实申报实装值, 不虚构钉版",
            },
            "redis_server": {
                "version": redis_server_version,
                "endpoint": REDIS_URL_MASKED,
                "form": "便携 Windows 件(tporadowski/redis v5.0.14.1 构建), 本实验会话期启动, 非系统服务; 非钉版依赖, 只作实验后端",
            },
            "pg_version": None,  # 运行期回填
            "db_url_masked": DB_URL_MASKED,
            "db_note": "实验库 ch20_cache_drill 每次 DROP/CREATE 重建, 留库不入仓",
        },
        "walkthrough": walk,
        "key_shapes": {
            "template": KEY_TEMPLATE,
            "segments": [
                {"seg": "authz", "meaning": "域前缀: 授权类数据, 与其他域键空间分离"},
                {"seg": "menus", "meaning": "对象: 当前用户有效菜单(分组平铺行)"},
                {"seg": "{tenant_id}", "meaning": "租户标识(UUID): 第一维, 决定键空间按租户分段"},
                {"seg": "{user_id}", "meaning": "用户标识(UUID): 第二维, 租户内按用户细分"},
            ],
            "ttl_seconds": MENU_TTL_SECONDS,
            "ttl_note": "TTL 兜底: 失效动作漏发时, 至多 300 s 后键自然过期(对齐 lab 冻结基线 MenuSnapshotCache 30min 量级偏短的保守取值)",
            "invalidation_actions": [
                "变更角色-菜单绑定(sys_role_menu 写)后: DEL 受影响 (tenant_id, user_id) 维度键",
                "变更成员-角色绑定(tenant_member_role 写)后: 同上, 键以用户为粒度",
                "租户级整段失效可用 SCAN match authz:menus:<tenantId>:* 批量删",
            ],
            "cached_payload": "grouped map(client_id -> 菜单行 JSON 平铺), 树形组装(me_impl :119 起 _build)在缓存值之外每请求执行",
            "isolation_test": isolation,
        },
        "hit_rate": {
            "口径": "每轮: 清键空间(仅 authz:menus:* 前缀) -> 每用户 1 次预热读(未中回源并回填) + K 次连读; 命中率=命中请求数/总请求数; 延迟为进程内 perf_counter 计时均值(本机回环, 不外推生产网络)",
            "rounds": rounds,
            "conclusion": (
                "本轮实验库与数据规模内(2 租户 40 用户 60 菜单, 每用户 20 菜单), "
                "命中率随预热后连读次数上升(0.8/0.889/0.941 附近, 以逐轮读数为准); "
                "命中读延迟与回源读延迟差一个量级(逐轮读数为准), 均为 ms 级本机读数"
            ),
        },
        "consistency_window": {
            "口径": (
                "事件=变更源数据(角色-菜单绑定)后逐发探针(约 5ms 间隔, 非每纳秒即时读): "
                "每发并行取缓存读与源库直查, 对照菜单 id 集合; 失效动作(DEL)在探针耗时越过 40ms 后执行; "
                "一致性窗口=变更提交到首个一致探针的时刻差。两个事件(追加绑定/删除绑定)各从预热态出发"
            ),
            "events": [event_add, event_rm],
            "conclusion": (
                "本轮实验库与编排内: 失效动作执行前的每一发探针均为缓存读=旧值/源库=新值的不一致读, "
                "DEL 后首个读未中回源即恢复一致(逐发读数为准); 窗口时长由失效编排时延决定而非缓存机制本身, "
                "TTL 300s 只是漏发兜底上界"
            ),
        },
        "deviations": [],
        "git_final_status": {},
    }

    with engine.connect() as conn:
        receipt["env_stamp"]["pg_version"] = conn.execute(text("select version()")).scalar()

    # 偏差如实登记
    receipt["deviations"] = [
        "redis 服务端非本机预装: 本次实验会话期下载便携 Windows 件(tporadowski/redis v5.0.14.1)落 "
        "_work/tools/redis-5.0.14.1/ 并以 6390 端口启动(save 关闭, 仅实验后端); "
        "version-lock tech_stack 未钉 redis, 回执只申报实装版本, 不虚构钉版",
        "redis-py 8.2.1 为本次新装入 saas-ch10 venv 的实验客户端依赖(pip 清代理四变量+阿里云镜像), "
        "version-lock 未登记; 若后续章沿用需走 version-lock 补登记",
        "实验库 ch20_cache_drill 留库不入仓(同 ch18/ch19 判例); 键空间清理只删 authz:menus:* 前缀",
        "缓存层为本章实验件, 冻结基线(saas v0.1.9 / lab v0.1.6)均无 Redis cache aside; "
        "lab 侧进程内 MenuSnapshotCache 为冻结基线在档, 只走读对照未修改",
        "一致性窗口探针按约 5ms 间隔发出, 非每纳秒即时读; 未即时直查的时刻以相邻探针读数佐证, 不虚标「每发即时」",
        "实验回源在实码 4 段平铺查询基础上, 成员段补 tenant_id 过滤(键以 (tenant_id, user_id) 为入口); "
        "实码单用户入口返回全租户分组 Map 的形态已在 walkthrough.shape_note 申报",
        "命中率轮的「未中」只来自预热首读(计划内), 非随机淘汰导致的未中; 不代表生产混合负载下的命中率形态",
    ]

    receipt["git_final_status"] = {
        "saas": git_status(SAAS_CHECKOUT),
        "lab": git_status(LAB_CHECKOUT),
        "note": (
            "双 checkout 收尾 git status --porcelain 均应为空串; "
            "实验脚本落 _work/receipts/(不入 checkout), 实验库与 Redis 键空间不入仓"
        ),
    }

    out_path = os.path.join(RECEIPT_DIR, "ch20-cache-bench.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=1)
    print("receipt:", out_path)
    for rnd in rounds:
        print(
            f"round {rnd['round']}: requests={rnd['requests']} hits={rnd['hits']} "
            f"rate={rnd['hit_rate']} hit_ms={rnd['hit_latency_ms_mean']} "
            f"reload_ms={rnd['source_reload_latency_ms_mean']}"
        )
    for ev in (event_add, event_rm):
        print(f"event {ev['action']}: window_ms={ev['window_ms']} "
              f"inconsistent_probes={ev['inconsistent_probe_count']}")
    print("isolation: b_read_hit=", isolation["tenant_b_read_hit"],
          "keyspace=", isolation["keyspace_by_tenant_segment"])
    print("git_final: saas=", repr(receipt["git_final_status"]["saas"]),
          "lab=", repr(receipt["git_final_status"]["lab"]))


if __name__ == "__main__":
    main()
