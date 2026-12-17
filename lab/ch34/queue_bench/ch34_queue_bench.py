# -*- coding: utf-8 -*-
# 用途: ch34《后台任务与消息队列深化》实测六段(队列四件套)——
#       (1) 可靠投递闭环: XADD -> 消费组 XREADGROUP 首投 -> 消费端在 XACK 前崩溃(不确认即断开)
#           -> XAUTOCLAIM 认领 pending(服务端不支持时按实测回退 XPENDING+XCLAIM, 路径落回执)
#           -> 处理完成 XACK, at-least-once 全程逐发留痕
#       (2) 重试退避实录: 必失败消息按 delivery count 逐轮递增重试, 计划退避间隔 vs 实测间隔同落回执
#       (3) 死信停泊: 重试上限耗尽 -> 消息转入独立死信 stream(入队留痕) + XACK 清收源 PEL
#           -> 死信经自有消费组出队(出队留痕), 停泊区可检可清
#       (4) 幂等消费对照(hook 场景核心): 同一业务消息(同 business_id)XADD 两次(流内两条目,
#           条目 ID 天然不同), 对照两形态: 无去重消费=归档副作用两发(归档表 2 行)
#           vs 带业务标识去重(SETNX 幂等键)=副作用一发(1 行)——「一条消息发两次, 归档做了两遍」
#       (5) 重放测试: XRANGE 全量回放历史消息到新消费组, 复核去重存储使重放零重复副作用(归档行数不变)
#       (6) 批量吞吐: 5000 条 XADD+消费+ACK 全链计时, 条/秒读数与逐段分段耗时
# 输入: 本机 PostgreSQL 127.0.0.1:54321 库 ch34_queue_drill(口令经 PGPASSWORD 环境变量注入,
#       连接串零口令; PG 不可用时回退本目录 sqlite 副本并在回执 deviation 申报)
#       + 本机 Redis 127.0.0.1:6391(便携件, 脚本自身负责起落子进程, 实验期启动非系统服务)
# Output: 同目录 ch34-queue-bench.json(六段 steps 逐发读数+环境戳+deviation 申报)
# 是否确定性: 六段结构断言/投递序列/归档行数/去重命中/死信迁移确定; 退避实测间隔与时延吞吐为
#           计时读数(如实申报不虚构, 回执带轮次说明)
# 复用提示: 换 DB 名/Redis 端口/键前缀/吞吐条数改顶部常量即可复跑; 实验库每次重建, 留库不入仓;
#           键空间清理只删 queue:* 与 idemp:* 前缀, 不 FLUSH 整实例; redis-py/服务端/Python/
#           DB 驱动版本一律运行期读取申报, 本文件不写死会过期的版本断言; Redis 复跑前置本可手工:
#           _work/tools/redis-5.0.14.1/redis-server.exe --port 6391 --save "" --bind 127.0.0.1
#           (脚本已内置同参子进程起落, 手工起则脚本自动复用不代杀)
import json
import os
import platform
import subprocess
import time
from datetime import datetime, timezone

import redis

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(RECEIPT_DIR))  # output/xr-know-026
REDIS_EXE = os.path.join(PROJECT_ROOT, "_work", "tools", "redis-5.0.14.1", "redis-server.exe")

PG_HOST, PG_PORT, DB_NAME, DB_USER = "127.0.0.1", 54321, "ch34_queue_drill", "postgres"
# 零口令形态: 只面向本实验库, 口令运行期由驱动从 PGPASSWORD 环境变量读取
DB_URL_MASKED = f"postgresql+psycopg2://{DB_USER}:****@{PG_HOST}:{PG_PORT}/{DB_NAME}"
SQLITE_PATH = os.path.join(RECEIPT_DIR, "ch34_queue_drill.sqlite3")
REDIS_HOST, REDIS_PORT = "127.0.0.1", 6391
REDIS_URL_MASKED = f"redis://{REDIS_HOST}:{REDIS_PORT}/0"

# ---------------------------------------------------------------- 键与组命名(申报口径)
STREAM_MAIN = "queue:task:main"    # 段① 可靠投递
STREAM_RETRY = "queue:task:retry"  # 段②③ 重试退避与死信来源
STREAM_DEAD = "queue:task:dead"    # 段③ 死信停泊区(独立 key)
STREAM_IDEM = "queue:task:idem"    # 段④⑤ 幂等对照与重放
STREAM_THPT = "queue:task:thpt"    # 段⑥ 吞吐
KEY_PREFIXES = ("queue:*", "idemp:*")

GROUP_MAIN = "worker-group"
CONSUMER_A = "worker-1"            # 首投消费者(崩溃位: 读后不确认)
CONSUMER_B = "worker-2"            # 接手消费者(XAUTOCLAIM/XCLAIM 认领方)

GROUP_RETRY = "retry-group"
CONSUMER_R = "retrier-1"
GROUP_DEAD = "dead-group"
CONSUMER_D = "deadletter-1"

GROUP_NAIVE = "archive-naive-group"    # 段④ 无去重对照形态
GROUP_DEDUPE = "archive-dedupe-group"  # 段④ 带业务标识去重形态
GROUP_REPLAY = "archive-replay-group"  # 段⑤ 回放新消费组

RETRY_BASE_S = 0.2      # 退避基值(秒)
RETRY_FACTOR = 2        # 退避倍率: planned = base * factor**(attempt-1), 上限截断
RETRY_CAP_S = 1.6       # 退避上限(秒)
RETRY_MAX_ATTEMPTS = 4  # 重试上限: 耗尽即入死信
THROUGHPUT_N = 5000     # 段⑥ 吞吐条数
CLAIM_MIN_IDLE_MS = 50  # 认领最小闲置毫秒: 首投后至少闲置此时长才允许被认领

# 重跑台账(阶段二如实申报; 修脚本只许本件)
RERUN_LOG = [
    "重跑#1(未入上轮回执): 环境缺 redis-py, 装入 _work/venv-ch02(redis 8.2.1 + "
    "sqlalchemy 2.1.10), 属环境准备非脚本缺陷",
    "重跑#2(段①-⑤已过, 段⑥炸): Windows time.monotonic 粒度 15.6ms, 段⑥ ack 段快于 "
    "一个 tick 测得 0.0 致除零——全脚本计时换 time.perf_counter(高分辨率单调钟); "
    "redis-py RESP3 探测对 5.x 服务端告警, 连接显式 protocol=2",
    "重跑#3(六段全过, 回执字段语义修正): 段② delivery_count_before_process 在 XCLAIM 前 "
    "取值, 第 2 轮起比处理时真实投递计数少 1——拆为 delivery_count_before_reclaim(认领前)"
    "+delivery_count_at_process(认领后=XCLAIM 使计数+1=轮次号, 断言对齐), 机制此前已由 "
    "末尾 times_delivered==上限 断言证实正确, 本跑为回执证据链可读性修正",
]


class TaskError(Exception):
    """消费动作失败的实验内异常形态; 处理抛异常即不确认, 消息留在待读列表。"""


# ---------------------------------------------------------------- Redis 子进程起落

class RedisProc:
    """便携 Redis 起落: 端口已在跑则复用不代杀; 本脚本起的进程由本脚本负责落。"""

    def __init__(self):
        self.proc = None
        self.started_here = False

    def start(self):
        # protocol=2: 便携 5.x 服务端无 RESP3, 显式声明免 redis-py 每次探测告警
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True, protocol=2)
        try:
            if r.ping():
                return r, "reused-pre-existing"
        except redis.exceptions.ConnectionError:
            pass
        if not os.path.exists(REDIS_EXE):
            raise FileNotFoundError(f"便携 redis 不在预期路径: {REDIS_EXE}")
        self.proc = subprocess.Popen(
            [REDIS_EXE, "--port", str(REDIS_PORT), "--save", "", "--bind", REDIS_HOST],
            cwd=os.path.dirname(REDIS_EXE),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        deadline = time.perf_counter() + 15
        last_err = None
        while time.perf_counter() < deadline:
            try:
                if r.ping():
                    self.started_here = True
                    return r, "started-by-script"
            except redis.exceptions.ConnectionError as exc:
                last_err = exc
                time.sleep(0.2)
        raise RuntimeError(f"redis 未在 15s 内就绪: {last_err}")

    def stop(self, r):
        if not self.started_here or self.proc is None:
            return "kept(pre-existing)"
        try:
            r.shutdown(nosave=True)  # 连接随关停断开, 驱动会抛连接异常, 属预期
        except Exception:
            pass
        try:
            self.proc.wait(timeout=10)
            how = "shutdown-nosave"
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            self.proc.wait(timeout=5)
            how = "terminate-fallback"
        return how


def purge_keyspace(r):
    """清空本实验键空间; SCAN 期间边扫边删会跳键, 复扫直到为空再返回删除总数。"""
    total = 0
    while True:
        keys = []
        for prefix in KEY_PREFIXES:
            keys.extend(r.scan_iter(match=prefix))
        if not keys:
            return total
        r.delete(*keys)
        total += len(keys)


def read_group(r, stream, group, consumer, start=">", count=50, block_ms=1000):
    """消费组读取并拍平; 历史 PEL 读取(start!=>)不带 BLOCK(服务端限制)。"""
    kwargs = {"count": count}
    if start == ">":
        kwargs["block"] = block_ms
    resp = r.xreadgroup(group, consumer, {stream: start}, **kwargs)
    out = []
    for _stream, entries in resp or []:
        out.extend(entries)
    return out


def pel_detail(r, stream, group):
    return r.xpending_range(stream, group, min="-", max="+", count=100)


def short_id(msg_id: str) -> str:
    ms, seq = msg_id.split("-")
    return f"..{ms[-3:]}-{seq}"


# ---------------------------------------------------------------- DB 层: PG 主路 + sqlite 回退

def pick_backend():
    """PG 可用即主路(要求 PGPASSWORD 注入); 不可用回退本目录 sqlite 副本。返回 (backend, note)。"""
    if os.environ.get("PGPASSWORD"):
        try:
            import psycopg2
            conn = psycopg2.connect(
                host=PG_HOST, port=PG_PORT, user=DB_USER,
                password=os.environ.get("PGPASSWORD"), dbname="postgres", connect_timeout=5,
            )
            conn.close()
            return "pg", "PG 就绪(口令经 PGPASSWORD 注入, 连接串零口令)"
        except Exception as exc:
            note = f"PG 连通失败({type(exc).__name__}), 回退本目录 sqlite 副本"
    else:
        note = "PGPASSWORD 未注入且 PG 不可用, 回退本目录 sqlite 副本"
    return "sqlite", note


def rebuild_db(backend):
    """重建实验库: PG=DROP/CREATE 数据库; sqlite=删旧文件, 连接时自建。"""
    if backend == "pg":
        import psycopg2
        conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, user=DB_USER,
            password=os.environ.get("PGPASSWORD"), dbname="postgres", connect_timeout=10,
        )
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f"DROP DATABASE IF EXISTS {DB_NAME} WITH (FORCE)")
        cur.execute(f"CREATE DATABASE {DB_NAME}")
        cur.close()
        conn.close()
    else:
        if os.path.exists(SQLITE_PATH):
            os.remove(SQLITE_PATH)


def make_engine(backend):
    import sqlalchemy
    if backend == "pg":
        url = (
            f"postgresql+psycopg2://{DB_USER}:{os.environ.get('PGPASSWORD', '')}"
            f"@{PG_HOST}:{PG_PORT}/{DB_NAME}"
        )
    else:
        url = f"sqlite:///{SQLITE_PATH}"
    return sqlalchemy.create_engine(url)


def build_archive_tables(engine):
    """归档两表: 无去重对照表 + 去重形态表, 各自独立计行, 两形态读数互不覆盖。"""
    from sqlalchemy import Column, DateTime, Integer, String, Text
    from sqlalchemy.orm import declarative_base

    Base = declarative_base()

    class ArchiveNaive(Base):
        __tablename__ = "archive_naive"
        id = Column(Integer, primary_key=True, autoincrement=True)
        business_id = Column(String(64), nullable=False)
        payload = Column(Text, nullable=False)
        archived_at = Column(DateTime, default=datetime.utcnow)

    class ArchiveDedupe(Base):
        __tablename__ = "archive_dedupe"
        id = Column(Integer, primary_key=True, autoincrement=True)
        business_id = Column(String(64), nullable=False)
        payload = Column(Text, nullable=False)
        archived_at = Column(DateTime, default=datetime.utcnow)

    Base.metadata.create_all(engine)
    return ArchiveNaive, ArchiveDedupe


def count_rows(engine, table_cls):
    from sqlalchemy import func, select
    with engine.connect() as conn:
        return conn.execute(select(func.count()).select_from(table_cls.__table__)).scalar()

# ---------------------------------------------------------------- 段① 可靠投递闭环

def claim_pending(r, stream, group, claimer, min_idle_ms):
    """认领 pending: 优先 XAUTOCLAIM(服务端 6.2+); 服务端不支持(unknown command)时
    按实测回退 XPENDING extended + XCLAIM 等价闭环, 所走路径如实落回执。"""
    path = None
    claimed = []
    try:
        resp = r.xautoclaim(
            stream, group, claimer, min_idle_time=min_idle_ms, start_id="0-0", count=50,
        )
        path = "XAUTOCLAIM"
        claimed = list(resp[1]) if resp else []  # 形态: [next_cursor, messages, (deleted)]
    except redis.exceptions.ResponseError as exc:
        if "unknown command" not in str(exc).lower():
            raise
        path = "XPENDING+XCLAIM(fallback)"
        pend = pel_detail(r, stream, group)
        ids = [p["message_id"] for p in pend]
        if ids:
            claimed = r.xclaim(
                stream, group, claimer, min_idle_time=min_idle_ms, message_ids=ids,
            )
    return path, claimed


def reliable_delivery(r):
    """at-least-once 闭环: XADD -> 首投(消费 A) -> A 在 XACK 前崩溃(不确认即断开)
    -> B 认领 pending -> B 处理完成 XACK。逐发留痕, PEL 全程计数。"""
    steps = []
    r.xgroup_create(STREAM_MAIN, GROUP_MAIN, id="0", mkstream=True)
    # 三条任务消息; 第三条为崩溃注入位
    published = []
    for k in (1, 2, 3):
        fields = {
            "task": f"report-generate-{k:02d}",
            "business_id": f"biz-main-{k:03d}",
            "payload": f"task-payload-{k:03d}",
        }
        msg_id = r.xadd(STREAM_MAIN, fields)
        published.append({"msg_id": msg_id, "msg_id_short": short_id(msg_id), "fields": fields})

    # 首投: 消费 A 读全部三条
    first = read_group(r, STREAM_MAIN, GROUP_MAIN, CONSUMER_A, start=">", count=10, block_ms=2000)
    assert [mid for mid, _ in first] == [p["msg_id"] for p in published], "首投顺序应与发布一致"
    crash_id = first[2][0]
    for idx, (msg_id, fields) in enumerate(first):
        if msg_id == crash_id:
            # 崩溃位: 处理动作完成但 XACK 未发出即断开——消息留在 A 的 PEL
            steps.append({
                "delivery": 1, "consumer": CONSUMER_A, "msg_id": msg_id,
                "msg_id_short": short_id(msg_id), "action": "process",
                "result": "crash-before-ack(不确认即断开)",
                "pel_pending_after": r.xpending(STREAM_MAIN, GROUP_MAIN)["pending"],
            })
            continue
        acked = r.xack(STREAM_MAIN, GROUP_MAIN, msg_id)
        steps.append({
            "delivery": 1, "consumer": CONSUMER_A, "msg_id": msg_id,
            "msg_id_short": short_id(msg_id), "action": "process+ack", "result": f"ack={acked}",
            "pel_pending_after": r.xpending(STREAM_MAIN, GROUP_MAIN)["pending"],
        })

    detail_after_crash = pel_detail(r, STREAM_MAIN, GROUP_MAIN)
    time.sleep((CLAIM_MIN_IDLE_MS + 100) / 1000.0)  # 攒 idle: 闲置时长过认领阈值
    pel_before_claim = r.xpending(STREAM_MAIN, GROUP_MAIN)

    # 接手: 消费 B 认领 A 遗留的 pending
    path, claimed = claim_pending(
        r, STREAM_MAIN, GROUP_MAIN, CONSUMER_B, CLAIM_MIN_IDLE_MS,
    )
    assert [mid for mid, _ in claimed] == [crash_id], "认领结果应恰为崩溃位那一条"
    detail_after_claim = pel_detail(r, STREAM_MAIN, GROUP_MAIN)
    for msg_id, fields in claimed:
        acked = r.xack(STREAM_MAIN, GROUP_MAIN, msg_id)
        steps.append({
            "delivery": 2, "consumer": CONSUMER_B, "msg_id": msg_id,
            "msg_id_short": short_id(msg_id), "action": "process+ack(claimed)", "result": f"ack={acked}",
            "claimed_via": path, "pel_pending_after": r.xpending(STREAM_MAIN, GROUP_MAIN)["pending"],
        })

    pel_final = r.xpending(STREAM_MAIN, GROUP_MAIN)
    assert pel_final["pending"] == 0, "闭环收口后 PEL 应清零"
    return {
        "published": published,
        "group_create": {"group": GROUP_MAIN, "start_id": "0", "mkstream": True},
        "steps": steps,
        "claim_path": path,
        "pel_before_claim": pel_before_claim,
        "pel_detail_after_crash": detail_after_crash,
        "pel_detail_after_claim": detail_after_claim,
        "pel_final": pel_final,
        "conclusion": (
            "首投三条中两条即时确认; 崩溃位消息在 XACK 前断开, 留在消费 A 待读列表"
            "(times_delivered=1); 消费 B 经认领入口接管该条(投递计数升为 2), 处理完成后确认, "
            "PEL 清零——投递语义为 at-least-once: 消息不丢, 副作用可能重复, 防重担子落在消费端幂等(段④)"
        ),
    }


# ---------------------------------------------------------------- 段② 重试退避实录

def retry_backoff(r):
    """必失败消息逐轮重试: delivery count 递增, 计划退避 vs 实测间隔同落回执。
    每轮经 XCLAIM 重投(投递计数 +1), 上限耗尽后由段③接手死信迁移。"""
    rounds = []
    r.xgroup_create(STREAM_RETRY, GROUP_RETRY, id="0", mkstream=True)
    fields = {"task": "retry-drill", "business_id": "biz-retry-001",
              "payload": "always-fails", "will_fail": "1"}
    msg_id = r.xadd(STREAM_RETRY, fields)

    def always_fails(_fields):
        raise TaskError("下游不可达(实验注入: 该消息处理必失败)")

    for attempt in range(1, RETRY_MAX_ATTEMPTS + 1):
        if attempt == 1:
            batch = read_group(r, STREAM_RETRY, GROUP_RETRY, CONSUMER_R,
                               start=">", count=10, block_ms=2000)
            assert [mid for mid, _ in batch] == [msg_id]
            before_reclaim, at_process = None, 1  # XREADGROUP 投递即计数 1
        else:
            pend = pel_detail(r, STREAM_RETRY, GROUP_RETRY)
            before_reclaim = pend[0]["times_delivered"]
            ids = [p["message_id"] for p in pend]
            batch = r.xclaim(STREAM_RETRY, GROUP_RETRY, CONSUMER_R,
                             min_idle_time=0, message_ids=ids)
            assert [mid for mid, _ in batch] == [msg_id]
            at_process = pel_detail(r, STREAM_RETRY, GROUP_RETRY)[0]["times_delivered"]
            assert at_process == attempt, "XCLAIM 使投递计数 +1, 处理时计数应等于轮次"

        try:
            always_fails(fields)
            raise AssertionError("必失败消息不应成功")
        except TaskError as exc:
            err = str(exc)
        planned = min(RETRY_BASE_S * (RETRY_FACTOR ** (attempt - 1)), RETRY_CAP_S)
        t0 = time.perf_counter()
        time.sleep(planned)
        measured = time.perf_counter() - t0
        rounds.append({
            "attempt": attempt,
            "delivery_count_before_reclaim": before_reclaim,
            "delivery_count_at_process": at_process,
            "msg_id_short": short_id(msg_id),
            "error": err,
            "planned_backoff_s": planned,
            "measured_backoff_s": round(measured, 4),
        })

    pel_final = r.xpending(STREAM_RETRY, GROUP_RETRY)
    assert pel_final["pending"] == 1
    detail = pel_detail(r, STREAM_RETRY, GROUP_RETRY)
    assert detail[0]["times_delivered"] == RETRY_MAX_ATTEMPTS, "投递计数应恰等于重试上限"
    return {
        "fields": fields, "msg_id": msg_id, "msg_id_short": short_id(msg_id),
        "policy": {
            "base_s": RETRY_BASE_S, "factor": RETRY_FACTOR, "cap_s": RETRY_CAP_S,
            "max_attempts": RETRY_MAX_ATTEMPTS,
            "formula": "planned = min(base * factor**(attempt-1), cap)",
        },
        "rounds": rounds,
        "pel_final": pel_final, "pel_detail_final": detail,
        "timing_note": "measured_backoff_s 为 sleep 实测墙钟(含调度开销), 略大于计划值为常态; "
                       "计时读数随轮次波动, 不作确定值申报",
        "conclusion": (
            "必失败消息经 4 轮投递(XREADGROUP 首投 1 次 + XCLAIM 重投 3 次), 投递计数逐轮 +1 "
            "且与轮次严格对齐; 退避间隔按指数计划逐轮翻倍, 实测墙钟与计划值同落回执"
        ),
    }


# ---------------------------------------------------------------- 段③ 死信停泊

def dead_letter(r, retry_state):
    """重试上限耗尽 -> 转入独立死信 stream(入队) + XACK 清收源 PEL + XDEL 清源流条目
    -> 死信经自有消费组出队检视。入队/出队双向留痕。"""
    msg_id = retry_state["msg_id"]
    orig_fields = dict(retry_state["fields"])
    attempts = retry_state["policy"]["max_attempts"]
    dead_fields = dict(orig_fields)
    dead_fields.update({
        "dead_reason": "retry-limit-exhausted",
        "attempts": str(attempts),
        "orig_stream": STREAM_RETRY,
        "orig_msg_id": msg_id,
        "dead_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    })
    dead_id = r.xadd(STREAM_DEAD, dead_fields)

    acked = r.xack(STREAM_RETRY, GROUP_RETRY, msg_id)          # PEL 清收
    xdel = r.xdel(STREAM_RETRY, msg_id)                        # 源流条目随删, 防再投
    pel_after = r.xpending(STREAM_RETRY, GROUP_RETRY)
    assert pel_after["pending"] == 0 and acked == 1, "源 PEL 应清零"

    # 出队: 死信消费组读取检视(停泊区可检可清)
    r.xgroup_create(STREAM_DEAD, GROUP_DEAD, id="0", mkstream=True)
    drained = read_group(r, STREAM_DEAD, GROUP_DEAD, CONSUMER_D, start=">", count=10, block_ms=2000)
    assert [mid for mid, _ in drained] == [dead_id]
    for dm_id, _df in drained:
        r.xack(STREAM_DEAD, GROUP_DEAD, dm_id)
    dead_pel = r.xpending(STREAM_DEAD, GROUP_DEAD)
    return {
        "dead_stream": STREAM_DEAD,
        "enqueue": {"msg_id": dead_id, "msg_id_short": short_id(dead_id), "fields": dead_fields},
        "source_cleanup": {"acked": acked, "xdel": xdel, "pel_after": pel_after},
        "drain": {
            "group": GROUP_DEAD, "consumer": CONSUMER_D,
            "drained": [{"msg_id": dm_id, "msg_id_short": short_id(dm_id)}
                        for dm_id, _ in drained],
            "pel_after": dead_pel,
        },
        "conclusion": (
            "重试上限耗尽的消息携死因/投递计数/源头定位(orig_stream+orig_msg_id)转入独立死信 "
            "stream 入队停泊; 源 PEL 经 XACK 清收、源流条目经 XDEL 移除, 消息不再被重投; "
            "死信 stream 自有消费组出队检视后确认, 停泊区可检可清, 处置权留给人工/后台任务"
        ),
    }

# ---------------------------------------------------------------- 段④ 幂等消费对照(hook 场景核心)

def idempotency_compare(r, engine, ArchiveNaive, ArchiveDedupe):
    """同一业务消息(同 business_id)XADD 两次 -> 无去重消费 vs 带业务标识去重消费对照。
    幂等键取 business_id 而非流条目 ID: 两次 XADD 条目 ID 天然不同, 按条目 ID 去重无效。"""
    from sqlalchemy.orm import Session

    def archive_row(table_cls, business_id, payload):
        with Session(engine) as session:
            session.add(table_cls(business_id=business_id, payload=payload))
            session.commit()

    idem_key = lambda bid: f"idemp:arch:{bid}"  # noqa: E731

    # 发送侧事故形态: 同一业务消息入队两次(重试器重复发布/发送端重发), 流内两条目
    dups = []
    for _ in range(2):
        fields = {"task": "email-archive", "business_id": "biz-1001",
                  "payload": "archive-me-once"}
        dups.append(r.xadd(STREAM_IDEM, fields))
    ctrl = r.xadd(STREAM_IDEM, {"task": "email-archive", "business_id": "biz-1002",
                                "payload": "control-message"})

    # 形态一: 无去重消费 -> 归档副作用两发
    r.xgroup_create(STREAM_IDEM, GROUP_NAIVE, id="0", mkstream=True)
    naive_steps = []
    for msg_id, fields in read_group(r, STREAM_IDEM, GROUP_NAIVE, "naive-1",
                                     start=">", count=10, block_ms=2000):
        archive_row(ArchiveNaive, fields["business_id"], fields["payload"])
        r.xack(STREAM_IDEM, GROUP_NAIVE, msg_id)
        naive_steps.append({"msg_id": msg_id, "msg_id_short": short_id(msg_id),
                            "business_id": fields["business_id"],
                            "side_effect": "archive-insert(1 row)"})
    naive_rows = count_rows(engine, ArchiveNaive)
    assert naive_rows == 3, "无去重形态: biz-1001 两行 + biz-1002 一行"

    # 形态二: 带业务标识去重(SETNX 幂等键) -> 副作用一发
    r.xgroup_create(STREAM_IDEM, GROUP_DEDUPE, id="0", mkstream=True)
    dedupe_steps = []
    for msg_id, fields in read_group(r, STREAM_IDEM, GROUP_DEDUPE, "deduper-1",
                                     start=">", count=10, block_ms=2000):
        bid = fields["business_id"]
        claimed = r.set(idem_key(bid), msg_id, nx=True)
        if claimed:
            archive_row(ArchiveDedupe, bid, fields["payload"])
            effect = "archive-insert(1 row)"
        else:
            effect = "deduped(skip: idempotency key already claimed)"
        r.xack(STREAM_IDEM, GROUP_DEDUPE, msg_id)
        dedupe_steps.append({"msg_id": msg_id, "msg_id_short": short_id(msg_id),
                             "business_id": bid, "setnx_claimed": bool(claimed),
                             "side_effect": effect})
    dedupe_rows = count_rows(engine, ArchiveDedupe)
    assert dedupe_rows == 2, "去重形态: biz-1001 一行 + biz-1002 一行"

    return {
        "sent": {"duplicate_msg_ids": [short_id(m) for m in dups],
                 "duplicate_entry_ids_distinct": dups[0] != dups[1],
                 "control_msg_id": short_id(ctrl),
                 "note": "两次 XADD 条目 ID 天然不同——幂等键必须取业务标识, 按流条目 ID 去重无效"},
        "naive": {"group": GROUP_NAIVE, "steps": naive_steps, "archive_rows": naive_rows,
                  "biz1001_rows": naive_rows - 1},
        "dedupe": {"group": GROUP_DEDUPE, "steps": dedupe_steps, "archive_rows": dedupe_rows,
                   "idempotency_key_template": "idemp:arch:{business_id}"},
        "hook_scene_verdict": (
            f"同一业务消息发两次: 无去重消费归档做了两遍(archive_naive {naive_rows} 行, "
            f"biz-1001 占 {naive_rows - 1} 行); 带业务标识去重后副作用一发(archive_dedupe "
            f"{dedupe_rows} 行)——事故本体与防重形态对照即 hook 场景核心素材"
        ),
    }


# ---------------------------------------------------------------- 段⑤ 重放测试

def replay_test(r, engine, ArchiveDedupe):
    """XRANGE 全量回放历史消息到新消费组: 去重存储兜底, 重放零重复副作用(归档行数不变)。"""
    from sqlalchemy.orm import Session
    rows_before = count_rows(engine, ArchiveDedupe)

    # 回放源: XRANGE 全段导出(重放不移动任何消费组游标, 源流原样)
    replay_source = [{"msg_id": mid, "business_id": fields["business_id"]}
                     for mid, fields in r.xrange(STREAM_IDEM)]

    # 新消费组从流头(id="0")重读全部历史 -> 走同一去重消费形态
    r.xgroup_create(STREAM_IDEM, GROUP_REPLAY, id="0", mkstream=True)
    steps = []
    for msg_id, fields in read_group(r, STREAM_IDEM, GROUP_REPLAY, "replayer-1",
                                     start=">", count=10, block_ms=2000):
        bid = fields["business_id"]
        claimed = r.set(f"idemp:arch:{bid}", msg_id, nx=True)
        if claimed:  # 理论上重放不应命中此分支——命中即说明去重存储有洞
            with Session(engine) as session:
                session.add(ArchiveDedupe(business_id=bid, payload=fields["payload"]))
                session.commit()
            effect = "archive-insert(不应发生)"
        else:
            effect = "deduped(replay: already archived)"
        r.xack(STREAM_IDEM, GROUP_REPLAY, msg_id)
        steps.append({"msg_id": msg_id, "msg_id_short": short_id(msg_id),
                      "business_id": bid, "setnx_claimed": bool(claimed),
                      "side_effect": effect})
    rows_after = count_rows(engine, ArchiveDedupe)
    assert rows_after == rows_before, "重放后归档行数必须不变"
    assert all(not s["setnx_claimed"] for s in steps), "重放所有消息都应命中去重存储"
    return {
        "replay_source": replay_source,
        "replay_group": {"group": GROUP_REPLAY, "start_id": "0", "consumer": "replayer-1"},
        "steps": steps,
        "archive_rows_before": rows_before, "archive_rows_after": rows_after,
        "conclusion": (
            "XRANGE 全段导出与首投条数一致; 新消费组从流头重放全量历史, 每条都命中既有幂等键, "
            "零新增归档行——重放安全的前提是去重存储独立于消费组存活(键在组外, 组删了键还在)"
        ),
    }


# ---------------------------------------------------------------- 段⑥ 批量吞吐

def throughput(r):
    """5000 条 XADD+消费+ACK 全链计时: 逐段分段耗时 + 条/秒读数。pipeline 批量发布/确认。"""
    per_stage = {}

    t0 = time.perf_counter()
    pipe = r.pipeline(transaction=False)
    for k in range(THROUGHPUT_N):
        pipe.xadd(STREAM_THPT, {"task": "thpt", "business_id": f"biz-thpt-{k:05d}",
                                "payload": f"payload-{k:05d}"})
    ids = pipe.execute()
    per_stage["xadd"] = time.perf_counter() - t0

    t0 = time.perf_counter()
    r.xgroup_create(STREAM_THPT, GROUP_MAIN, id="0", mkstream=True)
    per_stage["group_create"] = time.perf_counter() - t0

    t0 = time.perf_counter()
    consumed_ids = []
    while True:
        batch = read_group(r, STREAM_THPT, GROUP_MAIN, CONSUMER_A, start=">",
                           count=500, block_ms=500)
        if not batch:
            break
        consumed_ids.extend(mid for mid, _ in batch)
    per_stage["consume"] = time.perf_counter() - t0
    assert len(consumed_ids) == THROUGHPUT_N, f"应消费满 {THROUGHPUT_N} 条"

    t0 = time.perf_counter()
    pipe = r.pipeline(transaction=False)
    for i in range(0, len(consumed_ids), 1000):
        pipe.xack(STREAM_THPT, GROUP_MAIN, *consumed_ids[i:i + 1000])
    ack_counts = pipe.execute()
    per_stage["ack"] = time.perf_counter() - t0
    total_s = sum(per_stage.values())

    pel_final = r.xpending(STREAM_THPT, GROUP_MAIN)
    assert pel_final["pending"] == 0
    assert sum(ack_counts) == THROUGHPUT_N
    return {
        "count": THROUGHPUT_N,
        "per_stage_s": {k: round(v, 4) for k, v in per_stage.items()},
        "total_s": round(total_s, 4),
        "msgs_per_sec": {
            "overall": round(THROUGHPUT_N / total_s, 1),
            "xadd": round(THROUGHPUT_N / per_stage["xadd"], 1),
            "consume": round(THROUGHPUT_N / per_stage["consume"], 1),
            "ack": round(THROUGHPUT_N / per_stage["ack"], 1),
        },
        "consume_batching": "XREADGROUP count=500 循环至流空; 发布/确认走 pipeline(非事务)",
        "pel_final": pel_final,
        "timing_note": "计时读数随轮次与机器负载波动, 同环境重跑读数同源但数值不锁死; "
                       "本读数为一轮单次采样",
        "conclusion": (
            "5000 条全链(XADD 发布 -> 消费组批量读取 -> pipeline ACK)总耗实测, "
            "发布/消费/确认三段分段计时, PEL 收口清零, 无丢条"
        ),
    }


# ---------------------------------------------------------------- 收尾与回执

def main():
    proc = RedisProc()
    r, redis_how = proc.start()
    engine = None
    try:
        backend, backend_note = pick_backend()
        rebuild_db(backend)
        engine = make_engine(backend)
        ArchiveNaive, ArchiveDedupe = build_archive_tables(engine)

        purged = purge_keyspace(r)
        info = r.info("server")

        # 段① 可靠投递
        reliable = reliable_delivery(r)
        # 段② 重试退避
        retry_state = retry_backoff(r)
        # 段③ 死信停泊
        dead = dead_letter(r, retry_state)
        # 段④ 幂等对照
        idem = idempotency_compare(r, engine, ArchiveNaive, ArchiveDedupe)
        # 段⑤ 重放
        replay = replay_test(r, engine, ArchiveDedupe)
        # 段⑥ 吞吐
        thpt = throughput(r)

        installed = {"redis": redis.__version__, "python": platform.python_version()}
        try:
            import sqlalchemy
            installed["sqlalchemy"] = sqlalchemy.__version__
        except ImportError:
            installed["sqlalchemy"] = None
        if backend == "pg":
            import psycopg2
            installed["psycopg2"] = psycopg2.__version__

        deviations = []
        deviations.extend(RERUN_LOG)
        if redis_how == "reused-pre-existing":
            deviations.append("Redis 端口已在跑(同款便携件), 复用未代杀; 复跑前置同参")
        if backend == "sqlite":
            deviations.append(f"PG 不可用, 回退 sqlite 副本({os.path.basename(SQLITE_PATH)}); "
                              f"归档行数读数形态不变但非 PG 实测")
        else:
            deviations.append(backend_note)
        if reliable["claim_path"].startswith("XPENDING+XCLAIM"):
            deviations.append(
                "服务端不支持 XAUTOCLAIM(unknown command 实测拦截), 认领按 XPENDING+XCLAIM "
                "等价闭环回退; 认领语义一致(闲置阈值+投递计数+1), 命令面差异如实申报")
        deviations += [
            "段①崩溃位为模拟崩溃: 消费进程实际存活, 仅不发出 XACK 即停止处理——pending 归属"
            "与闲置时长语义同真崩溃, 但进程级断连未注入",
            "段②③共用 STREAM_RETRY: 重试上限耗尽由脚本内顺序接手死信迁移, 非独立后台进程仲裁",
            "段④事故形态由发送侧显式 XADD 两次构造(重试器重复发布/发送端重发的等价物), "
            "非消费端注入",
            "段⑥发布/确认走 pipeline, 消费 count=500 批量: 工程择优读数, 非逐条裸调用基线",
            "计时类读数(退避实测/吞吐)随轮次波动, 回执如实申报不虚构",
            f"键空间清理只删 {' 与 '.join(KEY_PREFIXES)} 前缀(本次启动清 {purged} 个残留键), "
            "不 FLUSH 整实例; 实验库留库不入仓(同 ch18-21 判例)",
        ]

        receipt = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "chapter": 34,
            "title": "后台任务与消息队列深化",
            "env_stamp": {
                "installed": installed,           # redis-py/Python/sqlalchemy/(psycopg2) 运行期读取
                "pinned": "队列链依赖版本 version-lock 未钉, 一律运行期申报实装值, 不虚构钉版",
                "redis_server": {
                    "version": info.get("redis_version", ""),
                    "endpoint": REDIS_URL_MASKED,
                    "port": REDIS_PORT,
                    "form": "便携 Windows 件(tporadowski/redis 构建), 实验期由脚本起落子进程, "
                            "非系统服务; 非钉版依赖, 只作实验后端",
                    "how": redis_how,
                    "exe": REDIS_EXE,
                    "xautoclaim_used": reliable["claim_path"],
                },
                "db": {
                    "backend": backend,
                    "version": None,               # 运行期回填
                    "db_url_masked": DB_URL_MASKED if backend == "pg"
                                     else f"sqlite:///{os.path.basename(SQLITE_PATH)}",
                    "db_name": DB_NAME if backend == "pg" else os.path.basename(SQLITE_PATH),
                    "note": "实验库每次重建, 留库不入仓; PG 口令经 PGPASSWORD 注入, 连接串零口令",
                },
            },
            "reliable_delivery": reliable,
            "retry_backoff": retry_state,
            "dead_letter": dead,
            "idempotency": idem,
            "replay": replay,
            "throughput": thpt,
            "deviations": deviations,
        }
        if backend == "pg":
            with engine.connect() as conn:
                from sqlalchemy import text
                receipt["env_stamp"]["db"]["version"] = conn.execute(
                    text("select version()")
                ).scalar()
        else:
            import sqlite3
            receipt["env_stamp"]["db"]["version"] = (
                f"sqlite {sqlite3.sqlite_version}(回退后端)"
            )

        out_path = os.path.join(RECEIPT_DIR, "ch34-queue-bench.json")
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(receipt, f, ensure_ascii=False, indent=1)

        print("receipt:", out_path)
        print(f"claim_path: {reliable['claim_path']} | pel_final: "
              f"{reliable['pel_final']['pending']}")
        for rd in retry_state["rounds"]:
            print(f"retry attempt {rd['attempt']} delivery_at_process="
                  f"{rd['delivery_count_at_process']} "
                  f"planned={rd['planned_backoff_s']}s measured={rd['measured_backoff_s']}s")
        print(f"dead_letter: {dead['dead_stream']} enqueue={dead['enqueue']['msg_id_short']} "
              f"drained={len(dead['drain']['drained'])}")
        print(f"idempotency: naive_rows={idem['naive']['archive_rows']} "
              f"dedupe_rows={idem['dedupe']['archive_rows']}")
        print(f"replay: rows_before={replay['archive_rows_before']} "
              f"rows_after={replay['archive_rows_after']}")
        print(f"throughput: {thpt['count']} msgs total={thpt['total_s']}s "
              f"({thpt['msgs_per_sec']['overall']} msgs/s)")
        print(f"db backend: {backend} | redis: {redis_how}")
    finally:
        proc.stop(r)
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    main()
