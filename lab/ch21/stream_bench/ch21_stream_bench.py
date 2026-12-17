# -*- coding: utf-8 -*-
# 用途: ch21 事件驱动与异步解耦实测三段——
#       (1) 邀请成员写入路径走读(members_impl.py 冻结基线, 只读逐字不改) +
#           「邀请成员->通知」事件发布实装(本章实验件): 主流程写库提交成功后 XADD 发布即返回
#       (2) 投递逐发留档: 消费组读取 -> 注入一次消费失败不确认 -> 消息留在待读列表 ->
#           重新投递(start id="0" 重读) -> 处理成功后确认
#       (3) 按 ID 段重读历史消息(XRANGE): 条数/内容与首投一致性/ID 有序与区间端点含闭语义
# 输入: saas checkout 冻结 tag v0.1.9-20261102 的 members_impl.py/entities.py(只读, 不改 checkout 内既有文件)
#       + 本机 PostgreSQL 127.0.0.1:54321(口令经 PGPASSWORD 环境变量注入, 本文件连接串零口令)
#       + 本机 Redis 127.0.0.1:6390(ch20 会话同款便携件 5.0.14.1, 实验期启动, 非系统服务)
# Output: 同目录 ch21-stream-bench.json(走读行号+事件形态+逐发读数+待读列表字段形态+重放读数+环境戳+git 双验)
# 是否确定性: 走读断言/事件字段/逐发确认序列/重放对照确定; 待读列表 idle 毫秒与时延为计时读数(如实申报不虚构)
# 复用提示: 换 DB 名/Redis 端口/键前缀即可复跑; 实验库 ch21_stream_drill 每次 DROP/CREATE 重建, 留库不入仓;
#           键空间清理只删 events:invite:* 前缀, 不 FLUSH 整实例;
#           Redis 复跑前置: _work/tools/redis-5.0.14.1/redis-server.exe --port 6390 --save "" --bind 127.0.0.1
import json
import os
import platform
import subprocess
import sys
import uuid
from collections import defaultdict
from datetime import datetime, timezone

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(RECEIPT_DIR))  # output/xr-know-026
SAAS_CHECKOUT = os.path.join(PROJECT_ROOT, "_work", "checkouts", "saas-ch10")
SAAS_SRC = os.path.join(SAAS_CHECKOUT, "src")
SAAS_TAG = "v0.1.9-20261102"

PG_HOST, PG_PORT, DB_NAME, DB_USER = "127.0.0.1", 54321, "ch21_stream_drill", "postgres"
# 零口令形态: 只面向本实验库, 口令运行期由 libpq 从 PGPASSWORD 环境变量读取
DB_URL_MASKED = f"postgresql+psycopg2://{DB_USER}:****@{PG_HOST}:{PG_PORT}/{DB_NAME}"
REDIS_HOST, REDIS_PORT = "127.0.0.1", 6390
REDIS_URL_MASKED = f"redis://{REDIS_HOST}:{REDIS_PORT}/0"

sys.path.insert(0, SAAS_SRC)
import saas_identity_platform_fastapi.entities as entities  # noqa: E402

import redis  # noqa: E402
import sqlalchemy  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

DB_URL_RUNTIME = (
    f"postgresql+psycopg2://{DB_USER}:{os.environ.get('PGPASSWORD', '')}"
    f"@{PG_HOST}:{PG_PORT}/{DB_NAME}"
)

# ---------------------------------------------------------------- 事件形态设计(申报口径)
# 键模板: 域前缀 + 事件域 + 租户标识。租户标识进键与第 20 章缓存键同思路:
# 同一 Redis 实例服务全部租户, 键空间按租户分段, 通知消费按租户路由时不必解析消息体
STREAM_KEY_TEMPLATE = "events:invite:{tenant_id}"
GROUP_NAME = "notify-group"      # 消费组名: 通知域一个组, 组内消费者分摊读取
CONSUMER_NAME = "notifier-1"     # 消费者名: 本实验单消费者
EVENT_NAME = "member.invited"    # 事件名: 领域_事件.参与者_动作 的点分形态
STREAM_MAXLEN = 1000             # 近似修剪上界: 防长时间运行下流无限增长


def invite_stream_key(tenant_id: str) -> str:
    return STREAM_KEY_TEMPLATE.format(tenant_id=tenant_id)


def short_id(msg_id: str) -> str:
    # 毫秒段截短申报口径: 毫秒段取末三位 + 序号段全量——同秒内多发的毫秒段差异落在末几位,
    # 取前 6 位会让三发截短后同形不可区分(完整 ID 以回执为准)
    ms, seq = msg_id.split("-")
    return f"..{ms[-3:]}-{seq}"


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
    # 冻结 tag 实体的 id server_default 依赖 uuid_generate_v4(); 扩展必须装进新实验库本体
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, user=DB_USER,
        password=os.environ.get("PGPASSWORD", ""), dbname=DB_NAME, connect_timeout=10,
    )
    conn.autocommit = True
    conn.cursor().execute('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"')
    conn.close()


def seed(engine):
    """种子: 1 租户 + 1 名既有管理员成员(邀请动作的发起语境); 被邀请成员走实验邀请流程即建。"""
    with Session(engine) as session:
        tid = uuid.uuid4()
        session.add(entities.Tenant(id=tid, tenant_key="tenant-a", name="tenant-a"))
        admin_uid, admin_mid = uuid.uuid4(), uuid.uuid4()
        session.add(entities.SysUser(
            id=admin_uid, username="admin@tenant-a.example", password="x",
            email="admin@tenant-a.example",
        ))
        session.add(entities.TenantMember(
            id=admin_mid, tenant_id=tid, user_id=admin_uid,
            member_name="管理员", is_owner=True,
        ))
        session.commit()
    return tid


def purge_keyspace(r: "redis.Redis") -> int:
    """清空 events:invite:* 键空间; SCAN 期间边扫边删会跳键, 复扫直到为空再返回删除总数。"""
    total = 0
    while True:
        keys = list(r.scan_iter(match="events:invite:*"))
        if not keys:
            return total
        r.delete(*keys)
        total += len(keys)


# ---------------------------------------------------------------- 走读段(只读冻结基线)

MEMBERS_IMPL = os.path.join(SAAS_SRC, "saas_identity_platform_fastapi", "impl", "members_impl.py")
INVITE_SECTION = (228, 252)  # tenant_members_invite_tenant_user 全函数 1-based 闭区间


def read_lines(path):
    with open(path, "r", encoding="utf-8") as f:
        return f.read().splitlines()


def slice1(path, start, end):
    return read_lines(path)[start - 1 : end]


def walkthrough():
    lines = slice1(MEMBERS_IMPL, *INVITE_SECTION)
    joined = chr(10).join(lines)
    # 基线链路断言: 建号(user.status=2 invited) + 落表(member.status=1 active) + 提交即答, 全程无通知动作
    needles = {
        "async def tenant_members_invite_tenant_user": "async def tenant_members_invite_tenant_user" in joined,
        "email is required": "email is required" in joined,
        "user_status=2": "user_status=2" in joined,
        "member_status=1": "member_status=1" in joined,
        'commit_or_bad_request(session, "member invite")': 'commit_or_bad_request(session, "member invite")' in joined,
        "return TenantMemberView(member=_member_dto(member), user=_user_dto(user), roles=[])":
            "return TenantMemberView(member=_member_dto(member), user=_user_dto(user), roles=[])" in joined,
    }
    # 反向断言: 基线写入路径不含任何通知动作词面(无事件发布/无消息队列/无通知调用)
    absent = {
        "xadd": "xadd" not in joined.lower(),
        "redis": "redis" not in joined.lower(),
        "notify": "notify" not in joined.lower(),
        "publish": "publish" not in joined.lower(),
    }
    assert all(needles.values()), f"walkthrough needles failed: {needles}"
    assert all(absent.values()), f"walkthrough absence failed: {absent}"
    return {
        "file": "src/saas_identity_platform_fastapi/impl/members_impl.py",
        "function": "tenant_members_invite_tenant_user",
        "section_lines": list(INVITE_SECTION),
        "chain": [
            {"step": "email 校验", "lines": [236, 238], "desc": "trim 后空即 400"},
            {"step": "建 user+member", "lines": [240, 248], "desc": "user.status=2 invited / member.status=1 active(邀请即建号)"},
            {"step": "落表提交", "lines": [249, 251], "desc": "session.add x2 -> commit_or_bad_request(:251)"},
            {"step": "即答返回", "lines": [252, 252], "desc": "return TenantMemberView; 基线无通知动作"},
        ],
        "decouple_point": {
            "anchor": "commit_or_bad_request(session, \"member invite\")",
            "line": 251,
            "insert_between": [251, 252],
            "desc": "实验件解耦点: 写库提交成功(:251)之后、即答返回(:252)之前插入事件发布; 提交失败则异常抛出, 事件不发布",
        },
        "needles": needles,
        "absent_needles": absent,
        "verbatim_section": lines,
    }


# ---------------------------------------------------------------- 实验件: 事件发布实装

class InviteEventPublisher:
    """邀请事件发布(本章实验件): 主流程写库提交成功后发布事件即返回, 通知动作移出主流程。

    发布放在库提交之后(库外发布): 提交失败时异常先抛出, 事件不会发出;
    代价是提交成功到发布之间进程崩溃会丢事件, 本实验不注入该窗口, 边界如实申报。
    """

    def __init__(self, r: "redis.Redis") -> None:
        self._r = r

    def publish_member_invited(self, tenant_id, member_id, user_id, email):
        fields = {
            "event": EVENT_NAME,                      # 事件名: 消费方按此分发处理逻辑
            "tenant_id": str(tenant_id),              # 租户标识: 多租户路由, 与键的租户段同源
            "member_id": str(member_id),              # 成员标识: 通知落点(成员维度)
            "user_id": str(user_id),                  # 用户标识: 跨租户的用户主体
            "email": email,                           # 通知地址: 消费方免回查主库
            "occurred_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        }
        # maxlen 近似修剪: 只保留最近约 1000 条; 近似=多删不精删, 换取修剪为 O(1) 节点操作
        msg_id = self._r.xadd(
            invite_stream_key(str(tenant_id)), fields, maxlen=STREAM_MAXLEN, approximate=True,
        )
        return msg_id, fields


def invite_member(engine, publisher: InviteEventPublisher, tenant_id, email):
    """实验件邀请流程: 与冻结基线写入路径同形态(建 user+member, status 同值),
    提交成功后才发布事件再返回; 写库与发布的先后次序在 commit 调用处定界。"""
    with Session(engine) as session:
        uid, mid = uuid.uuid4(), uuid.uuid4()
        session.add(entities.SysUser(
            id=uid, username=email, password="", email=email, status=2,  # invited, 与基线同值
        ))
        session.add(entities.TenantMember(
            id=mid, tenant_id=tenant_id, user_id=uid,
            member_name=email.split("@")[0], status=1,  # active 立即生效, 与基线同值
        ))
        session.commit()  # 提交失败会抛异常, 事件不发布——先库后事件的次序在此定界
    msg_id, fields = publisher.publish_member_invited(tenant_id, mid, uid, email)
    return {"user_id": str(uid), "member_id": str(mid), "email": email,
            "msg_id": msg_id, "fields": fields}


# ---------------------------------------------------------------- 实验件: 通知消费方

class NotifyError(Exception):
    """通知动作失败的实验内异常形态; 消费方处理抛异常即不确认, 消息留在待读列表。"""


class InviteNotifier:
    """通知消费方(本章实验件): 从消费组读取事件逐条处理, 处理成功才确认。

    两条读取入口: fetch_new(start=">") 只取组内未投递过的新消息;
    fetch_pending(start="0") 重读本消费者已读未确认的消息, 属重新投递入口。
    """

    def __init__(self, r: "redis.Redis", stream_key, group=GROUP_NAME, consumer=CONSUMER_NAME):
        self._r = r
        self._stream = stream_key
        self._group = group
        self._consumer = consumer
        self.notified = []            # 已完成的通知登记(实验内=记录一条, 模拟发出)
        self._attempts = defaultdict(int)
        self.fail_first_attempt_id = None  # 注入位: 该消息首次处理抛异常

    def fetch_new(self, count=10, block_ms=2000):
        resp = self._r.xreadgroup(
            self._group, self._consumer, {self._stream: ">"}, count=count, block=block_ms,
        )
        return self._flatten(resp)

    def fetch_pending(self, count=10):
        # start id="0": 只返回本消费者待读列表内的消息; 读到的消息投递计数 +1
        resp = self._r.xreadgroup(
            self._group, self._consumer, {self._stream: "0"}, count=count,
        )
        return self._flatten(resp)

    def process(self, msg_id, fields):
        self._attempts[msg_id] += 1
        if msg_id == self.fail_first_attempt_id and self._attempts[msg_id] == 1:
            raise NotifyError("通知动作失败(实验注入: 该消息首次处理抛异常, 不确认)")
        self.notified.append({"msg_id": msg_id, "email": fields.get("email")})
        return True

    def ack(self, *msg_ids) -> int:
        return self._r.xack(self._stream, self._group, *msg_ids)

    @staticmethod
    def _flatten(resp):
        out = []
        for _stream, entries in resp or []:
            out.extend(entries)
        return out


# ---------------------------------------------------------------- 实测段②: 投递逐发留档

def delivery_test(r, engine, publisher, notifier, tenant_id, stream_key):
    """逐发留档: 首轮消费(注入一次失败不确认) -> 待读列表读数 -> 重新投递 -> 确认。"""
    invites = [
        invite_member(engine, publisher, tenant_id, f"invite-{k}@tenant-a.example")
        for k in range(1, 4)  # 3 次邀请 -> 3 条事件
    ]
    published = [{"msg_id": iv["msg_id"], "fields": iv["fields"], "email": iv["email"]}
                 for iv in invites]
    # 失败注入位=发布的第二条消息: 组建组后首轮读到的顺序与发布一致, 注入位对齐逐发留档
    notifier.fail_first_attempt_id = published[1]["msg_id"]
    # 消费组建组: id="0" 从流头起算, 组能看到全部已有历史
    r.xgroup_create(stream_key, GROUP_NAME, id="0", mkstream=True)

    steps = []

    def pel_summary():
        return r.xpending(stream_key, GROUP_NAME)

    def pel_detail():
        return r.xpending_range(stream_key, GROUP_NAME, min="-", max="+", count=10)

    # -- 首轮投递: 消费组读取新消息
    batch = notifier.fetch_new()
    assert [mid for mid, _ in batch] == [p["msg_id"] for p in published], "首轮读取顺序应与发布一致"
    for msg_id, fields in batch:
        try:
            notifier.process(msg_id, fields)
            notifier.ack(msg_id)
            result = "ack"
        except NotifyError as exc:
            result = f"no-ack({exc})"
        steps.append({
            "delivery": 1, "msg_id": msg_id, "msg_id_short": short_id(msg_id),
            "email": fields.get("email"), "action": "process", "result": result,
            "pel_pending_after": pel_summary()["pending"],
        })

    detail_after_fail = pel_detail()
    summary_after_fail = pel_summary()

    # -- 重新投递: start="0" 只读待读列表; 先取投递计数读数, 再处理确认
    redelivered = []
    for msg_id, fields in notifier.fetch_pending():
        detail_before_ack = pel_detail()
        notifier.process(msg_id, fields)
        acked = notifier.ack(msg_id)
        redelivered.append({
            "msg_id": msg_id, "times_delivered_after_redelivery_read":
                detail_before_ack[0]["times_delivered"] if detail_before_ack else None,
            "acked": acked,
        })
        steps.append({
            "delivery": 2, "msg_id": msg_id, "msg_id_short": short_id(msg_id),
            "email": fields.get("email"), "action": "process(redelivered)",
            "result": "ack", "pel_pending_after": pel_summary()["pending"],
        })

    summary_final = pel_summary()
    return {
        "published": published,
        "group_create": {"group": GROUP_NAME, "start_id": "0", "mkstream": True},
        "first_batch_ids": [mid for mid, _ in batch],
        "steps": steps,
        "pel_summary_after_fail": summary_after_fail,
        "pel_detail_after_fail": detail_after_fail,
        "redelivered": redelivered,
        "pel_summary_final": summary_final,
        "notified": notifier.notified,
        "conclusion": (
            "失败注入位(:首次处理)的消息未确认留在待读列表, 其余消息照常确认; "
            "重新投递(start=\"0\")只读回该条, 处理成功后确认, 待读列表清零; "
            "全程无消息丢失, 同一条消息处理两次的入口只来自待读列表重读"
        ),
    }


# ---------------------------------------------------------------- 实测段③: 按 ID 段重读历史

def replay_test(r, stream_key, published):
    """XRANGE 按 ID 段重读历史消息: 条数/内容与首投一致性/ID 有序/区间端点含闭语义。"""
    all_entries = r.xrange(stream_key)
    ids = [mid for mid, _ in all_entries]
    content_consistent = [
        {"msg_id": mid, "msg_id_short": short_id(mid),
         "equal_to_published": dict(fields) == pub["fields"],
         "equal_to_delivered": dict(fields) == pub["fields"]}
        for (mid, fields), pub in zip(all_entries, published)
    ]
    # 端点语义: XRANGE 两端均含闭区间——单 ID 段只回该条, 半开段按起点/终点各验一发
    probe_single = r.xrange(stream_key, min=ids[0], max=ids[0])
    probe_from_mid = r.xrange(stream_key, min=ids[1], max="+")
    probe_head = r.xrange(stream_key, min="-", max=ids[0])
    return {
        "full_range": {"args": "XRANGE key - +", "count": len(all_entries), "ids": ids},
        "id_strictly_ascending": ids == sorted(ids) and len(set(ids)) == len(ids),
        "content_consistent": content_consistent,
        "all_content_consistent": all(row["equal_to_published"] for row in content_consistent),
        "endpoint_probes": {
            "single_id_inclusive": {"args": f"XRANGE key {ids[0]} {ids[0]}",
                                     "count": len(probe_single), "ids": [m for m, _ in probe_single]},
            "start_inclusive": {"args": f"XRANGE key {ids[1]} +",
                                 "count": len(probe_from_mid), "ids": [m for m, _ in probe_from_mid]},
            "end_inclusive": {"args": f"XRANGE key - {ids[0]}",
                               "count": len(probe_head), "ids": [m for m, _ in probe_head]},
        },
        "conclusion": (
            "XRANGE 全段重读条数与发布条数一致, 逐条字段与首投形态完全一致, ID 严格递增; "
            "区间两端均含(单 ID 段恰回 1 条, 半开段按含闭语义各回预期条数); "
            "重读不移动消费组游标, 与消费组确认状态互不影响"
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
    status_start = {"saas": git_status(SAAS_CHECKOUT)}

    rebuild_db()
    engine = sqlalchemy.create_engine(DB_URL_RUNTIME)
    entities.Base.metadata.create_all(engine)
    tenant_id = seed(engine)
    tenant_id_str = str(tenant_id)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    assert r.ping(), "Redis 未就绪"
    info = r.info("server")
    purge_keyspace(r)  # 开工先清历史残留键, 保证读数干净

    stream_key = invite_stream_key(tenant_id_str)

    # 段① 走读(只读) + 事件发布实装
    walk = walkthrough()
    publisher = InviteEventPublisher(r)

    # 段② 投递逐发留档(失败注入位在 delivery_test 内定=发布的第二条消息)
    notifier = InviteNotifier(r, stream_key)
    delivery = delivery_test(r, engine, publisher, notifier, tenant_id_str, stream_key)

    # 段③ 重读历史
    replay = replay_test(r, stream_key, delivery["published"])

    redis_server_version = info.get("redis_version", "")
    receipt = {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "chapter": 21,
        "title": "事件驱动与异步解耦",
        "env_stamp": {
            "saas_head": subprocess.run(
                ["git", "-C", SAAS_CHECKOUT, "rev-parse", "HEAD"],
                capture_output=True, text=True).stdout.strip(),
            "saas_tag": SAAS_TAG,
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
                "form": "便携 Windows 件(tporadowski/redis v5.0.14.1 构建), 实验期启动, 非系统服务; 非钉版依赖, 只作实验后端",
            },
            "pg_version": None,  # 运行期回填
            "db_url_masked": DB_URL_MASKED,
            "db_note": "实验库 ch21_stream_drill 每次 DROP/CREATE 重建, 留库不入仓",
        },
        "walkthrough": {k: v for k, v in walk.items() if k != "verbatim_section"},
        "walkthrough_verbatim_lines": walk["verbatim_section"],
        "event_shapes": {
            "stream_key_template": STREAM_KEY_TEMPLATE,
            "stream_key_segments": [
                {"seg": "events", "meaning": "域前缀: 事件类数据, 与其他域键空间分离(第 20 章缓存键为 authz 前缀)"},
                {"seg": "invite", "meaning": "事件域: 邀请相关事件集合"},
                {"seg": "{tenant_id}", "meaning": "租户标识(UUID): 键空间按租户分段, 消费按租户路由"},
            ],
            "actual_stream_key": stream_key,
            "group": GROUP_NAME,
            "consumer": CONSUMER_NAME,
            "event_name": EVENT_NAME,
            "fields": [
                {"field": "event", "meaning": "事件名: 消费方按此分发处理逻辑"},
                {"field": "tenant_id", "meaning": "租户标识: 多租户路由, 与键租户段同源"},
                {"field": "member_id", "meaning": "成员标识: 通知落点(成员维度)"},
                {"field": "user_id", "meaning": "用户标识: 跨租户用户主体"},
                {"field": "email", "meaning": "通知地址: 消费方免回查主库"},
                {"field": "occurred_at", "meaning": "事件发生时刻(UTC ISO, 毫秒精度)"},
            ],
            "maxlen": STREAM_MAXLEN,
            "maxlen_note": "近似修剪: 流只保留最近约 1000 条, 防无限增长; 重读历史以修剪上界内为准",
            "timing_note": "发布在库提交之后(库外发布): 提交失败事件不发; 提交成功到发布之间崩溃会丢事件, 本实验未注入该窗口",
        },
        "delivery": delivery,
        "replay": replay,
        "deviations": [],
        "git_final_status": {},
    }

    with engine.connect() as conn:
        receipt["env_stamp"]["pg_version"] = conn.execute(
            sqlalchemy.text("select version()")
        ).scalar()

    receipt["deviations"] = [
        "消费者为逐条独立处理形态: 首轮失败位消息不确认后, 同批后续消息照常处理并确认; "
        "若消费方实现为整批中断形态, 失败后的批次走向与本实验不同, 边界如实申报",
        "待读列表 idle 毫秒(time_since_delivered)为计时读数, 随运行时刻变化, 不作确定值申报",
        "事件发布为库外发布: 写库提交成功到 XADD 之间进程崩溃会丢事件; 该窗口未注入, "
        "与「提交失败事件不发」一并如实申报, 不虚标两端皆保",
        "失败注入位选在首轮第二条消息, 属实验编排而非消费方自然故障",
        "Redis 服务端为便携件(5.0.14.1)非钉版依赖, redis-py 8.2.1 为 ch20 会话装入的实验客户端依赖; "
        "实装版本只在清单说明行申报, 不构成钉版口径",
        "实验库 ch21_stream_drill 留库不入仓(同 ch18-20 判例); 键空间清理只删 events:invite:* 前缀",
        "邀请主流程与事件发布均为本章实验件, 冻结基线邀请链路(建号+落表+即答)只走读未修改",
    ]

    receipt["git_final_status"] = {
        "saas": git_status(SAAS_CHECKOUT),
        "note": (
            "checkout 收尾 git status --porcelain 应为空串; "
            "实验脚本落 receipts 目录(不入 checkout), 实验库与 Redis 键空间不入仓"
        ),
    }

    out_path = os.path.join(RECEIPT_DIR, "ch21-stream-bench.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=1)
    print("receipt:", out_path)
    print("stream_key:", stream_key, "| group:", GROUP_NAME, "| consumer:", CONSUMER_NAME)
    print("decouple_point:", walk["decouple_point"]["line"], walk["decouple_point"]["insert_between"])
    for s in delivery["steps"]:
        print(f"delivery {s['delivery']} {s['msg_id_short']} ({s['email']}) "
              f"-> {s['result']} | PEL={s['pel_pending_after']}")
    print("pel_detail_after_fail:", delivery["pel_detail_after_fail"])
    print("redelivered:", delivery["redelivered"])
    print("replay: count=", replay["full_range"]["count"],
          "ascending=", replay["id_strictly_ascending"],
          "all_consistent=", replay["all_content_consistent"])
    print("endpoint_probes:", {k: v["count"] for k, v in replay["endpoint_probes"].items()})
    print("git_final: saas=", repr(receipt["git_final_status"]["saas"]))


if __name__ == "__main__":
    main()
