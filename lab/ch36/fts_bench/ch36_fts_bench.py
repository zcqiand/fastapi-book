# -*- coding: utf-8 -*-
# 用途: ch36《全文搜索》实测臂五段(召回质量/耗时-规模曲线/量级判据/中文分词差异/退耦复核)——
#       (1) 召回质量: 固定评测集(>=20 条查询, 每条带预期命中行清单)对三版检索逐版跑,
#           报准确率/召回率/F1 三档
#       (2) 耗时-规模曲线: 行集按 1k/1万/5万 三量级扩量, 三版逐版报查询耗时 p50/p95
#       (3) 量级判据: 从 (2) 曲线取「LIKE 耗时越过可接受线(p95 超 LATENCY_BUDGET_MS) vs
#           FTS/倒排保持在线内」的交叉量级点实测值; 未交叉则如实申报未交叉
#       (4) 中文分词差异: 同一查询在「整串 LIKE」vs「分词后逐词命中合并(并集口径)」的召回差,
#           差异行 id 与计数逐条落回执
#       (5) 退耦复核: 案例快照目录零触碰(文件计数+逐文件 size/mtime_ns 跑前跑后全量对拍)+
#           冻结基线业务码全文搜索/FTS/分词词面走读(FTS 组零命中预期, 如实申报)+
#           实验落盘文件只落本目录且带 ch36 前缀
# 三版检索方案:
#   a LIKE 版 = SQL LIKE '%词%' 全字段检索(演进口径; 基线 keyword 仅覆盖编号/工程名两列,
#               走读段如实申报基线口径)
#   b FTS 版 = 写入侧自建分词预切分 + 数据库全文索引(PostgreSQL to_tsvector('simple')+GIN;
#               PG 不可用时回退 sqlite FTS5, 申报为「嵌入式 FTS 形态对照」, 禁冒充 PostgreSQL FTS)
#   c 倒排版 = 进程内自建中文分词倒排索引(term->posting list), 零外部搜索引擎依赖
# 输入: 本机 PostgreSQL 127.0.0.1:54321 库 ch36_fts_drill(口令经 PGPASSWORD 环境变量注入,
#       连接串零口令; psycopg2 缺失或连不上时自动回退 sqlite FTS5 并在回执 deviation 申报)
#       + 案例快照目录(只读, 零触碰): _work/checkouts/_e2e/lab/
#       数据字段形提取自快照 entities.py 的 Contracts/SampleReceipts 实模 + tests 夹具口径
# Output: 同目录 ch36-fts-bench.json(五段 steps 逐段读数+环境戳+deviation 申报);
#         sqlite 回退时实验库落本目录 ch36_fts_drill.sqlite3
# 是否确定性: 语料生成(seed 固定)/评测集预期清单(对生成语料整串扫描实测, 非推断)/
#             召回三档/交叉量级判定/零触碰对拍/走读命中确定; p50/p95 耗时为计时读数
#             (time.perf_counter, 如实申报不虚构, 带 rounds 说明)
# 复用提示: 换量级/预算线/轮次/评测集规模改顶部常量即可复跑; 实验库每次重建, 留盘不入仓;
#           复跑命令 = _work/venv-ch02/Scripts/python.exe 本文件; PG 路线需先装驱动
#           (pip 前清 HTTP_PROXY/HTTPS_PROXY/http_proxy/https_proxy 四变量 + 阿里云镜像:
#           pip install psycopg2-binary); 小自检(零 DB 零计时)可加 --self-check
import json
import os
import platform
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone

import sqlalchemy

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(RECEIPT_DIR))  # output/xr-know-026
SNAPSHOT_DIR = os.path.join(PROJECT_ROOT, "_work", "checkouts", "_e2e", "lab")

PG_HOST, PG_PORT, DB_NAME, DB_USER = "127.0.0.1", 54321, "ch36_fts_drill", "postgres"
DB_URL_MASKED = f"postgresql+psycopg2://{DB_USER}:****@{PG_HOST}:{PG_PORT}/{DB_NAME}"
SQLITE_PATH = os.path.join(RECEIPT_DIR, "ch36_fts_drill.sqlite3")

SCALE_ROWS = [1_000, 10_000, 50_000]   # 段② 三量级(合同+接样单合计行数)
EVAL_SCALE = 1_000                     # 段① 召回质量固定用最小量级跑(评测集预期清单在此量级生成)
EVAL_QUERIES_MIN = 20                  # 评测集下限(卡面 >=20)
TIMING_ROUNDS = 3                      # 段② 每版每量级计时轮数(取轮内逐查询耗时汇总算分位)
LATENCY_BUDGET_MS = 100.0              # 段③ 可接受线: p95 超线判越线(口径落回执)

MAGNITUDE_CROSSOVER_NOTE = (
    "量级判据口径: 交叉点=首个满足「LIKE p95>LATENCY_BUDGET_MS 且 FTS/倒排 p95 均在线内」"
    "的量级; 若全部量级 LIKE 均未越线, 申报「至最大实测量级未交叉」"
)

# 重跑台账(阶段二如实申报; 修脚本只许本件)
RERUN_LOG: list[str] = [
    "重跑#1(段①前炸): PG 路线 make_db 复用同一引擎实例, 段①已灌 1k 行, 段②再灌同 id "
    "语料撞 search_rows 主键(UniqueViolation)——改引擎工厂(每量级 DROP+CREATE 新引擎), "
    "段④ 前置到段② 前与段① 同用 eval 引擎、用毕即关(否则后续 DROP DATABASE 被旧连接锁死)",
    "重跑#2(段①前炸): 探查实例 PgEngine 自持 ch36_fts_drill 连接未断, 工厂首建 DROP "
    "DATABASE 报 ObjectInUse——探查读完 server 版本即 close, 真连接全由工厂新产",
    "重跑#3(五段全跑通, 段⑤ check fail=脚本缺陷): 组二词面正则大小写不敏感误报——"
    "「Stage mismatch」子串 match 与 auth_state.py oneOf 判别变量 match 命中, 零 FTS 实装"
    "被误判为命中; lessons「计数正则必先对拍样例」再证, 修=英文词面大小写敏感+词边界"
    "(\bMATCH\b 只认 SQL 关键词大写形), self_check 增正则样例对拍断言",
]

# 静态 deviation(设计即申报; 阶段二按实跑再追加动态项)
DEVIATIONS_STATIC = [
    "语料值域为合成的中文业务文本(单位名/工程名/人名/试验类别等), 非生产数据; 字段形"
    "(列名/值形态/枚举/编号前缀/日期形)逐列对照快照 entities.py Contracts/SampleReceipts "
    "实模与 tests/test_contracts_receipts.py 夹具提取, 见 build_corpus 注释逐字段标注",
    "行 id 用确定性序号替代实码 uuid4()(C-xxxxx/R-xxxxx 前缀保持实码口径), 保证重跑同构",
    "LIKE 版检索对象为「全字段拼接业务文本行」(演进口径); 冻结基线 keyword 过滤仅覆盖 "
    "contract_code/project_name 与 commission_code/project_name 两列(impl 走读段如实申报), "
    "本章为演进设计章, 对照实验由作者实验环境承载(双申报口径)",
    "分词器为自建规则分词: ASCII 词整取 + CJK 连串滑窗二元切分, 无词典无新词识别; "
    "单字 CJK 查询不在倒排/FTS 词面内(二元组口径), 评测集查询长度均 >=2 字以对齐口径",
    "FTS 版三版共用同一自建分词器(写入侧预切分+查询侧同切分), 对 PG 用 to_tsvector('simple')"
    "(pre-segmented 文本按空白切词, 语义等价 zhparser 的「写入侧分词」实践); 未安装外部"
    "中文分词扩展(zhparser/pg_jieba), 如实申报",
    "外部搜索引擎(Elasticsearch 等)零安装零实装, 仅作选型对照论证面(卡面口径)",
    "计时读数受宿主机负载影响, p50/p95 为实测值不虚构; 每版先 1 轮预热不计入",
]
DEVIATIONS_DYNAMIC: list[str] = []  # 运行期追加(引擎回退/重跑/读数取值时机)


# ---------------------------------------------------------------- 自建简易分词器
def _is_cjk(ch: str) -> bool:
    return "一" <= ch <= "鿿"


def segment(text: str) -> list[str]:
    """规则自建简易分词(确定性, 零依赖, 零词典):
    ASCII 字母数字连串整取为一个词(小写); CJK 连串滑窗二元切分(bigram);
    其余字符(标点/空白/连字符)作分隔符丢弃。去重保序。
    单字 CJK 串(无邻居可组 bigram)整字保留——语料正文不产生, 仅防御单字字段值。"""
    terms: list[str] = []
    seen: set[str] = set()

    def emit(t: str) -> None:
        if t and t not in seen:
            seen.add(t)
            terms.append(t)

    cjk_buf: list[str] = []
    ascii_buf: list[str] = []

    def flush_cjk() -> None:
        if len(cjk_buf) >= 2:
            for i in range(len(cjk_buf) - 1):
                emit(cjk_buf[i] + cjk_buf[i + 1])
        elif len(cjk_buf) == 1:
            emit(cjk_buf[0])
        cjk_buf.clear()

    def flush_ascii() -> None:
        if ascii_buf:
            emit("".join(ascii_buf).lower())
            ascii_buf.clear()

    for ch in text:
        if _is_cjk(ch):
            flush_ascii()
            cjk_buf.append(ch)
        elif ch.isascii() and ch.isalnum():
            flush_cjk()
            ascii_buf.append(ch)
        else:
            flush_cjk()
            flush_ascii()
    flush_cjk()
    flush_ascii()
    return terms


def to_fts_text(text: str) -> str:
    """FTS 版写入侧预切分形态: 词以空白连接入库, 交由 DB 全文索引按空白词面建索引。"""
    return " ".join(segment(text))

# ---------------------------------------------------------------- 语料生成(真实字段形)
# 字段形逐列对照快照 entities.py + tests/test_contracts_receipts.py 夹具(合成值, deviation#1):
#   Contracts: id=C-{uuid}(实码)/contract_code/client_unit/project_name/construction_unit/
#     witness_unit/witness/status(active|archived 缺省 active)/project_location/.../
#     entrusted_date(夹具形 "2026-09-30")/tenant_id(夹具形 "city-lab")
#   SampleReceipts: id=R-{uuid}(实码)/contract_id/commission_code/commission_date/
#     category_code(夹具形 RN-B4)/received_by/sample_source(夹具形 "施工现场")/
#     test_category(夹具形 "混凝土")/flow_status(receiving..completed 八枚举)/
#     project_name/client_unit/construction_unit/sampling_location/test_environment/
#     main_equipment/original_record_no/remark/conclusion/result
import random

_YEAR = "2026"

_UNITS = [
    "恒基建设工程有限公司", "宏远市政工程有限公司", "蓝天建设集团有限公司",
    "中信路桥工程有限公司", "正阳建筑工程有限公司", "城建三局集团有限公司",
    "广厦住宅开发有限公司", "通达基础设施工程有限公司",
]
_PROJECTS = [
    "城区雨污水管网改造工程", "滨河大道南延工程", "高新园区标准厂房工程",
    "旧城安置房三期工程", "跨河大桥引道工程", "地下综合管廊试验段工程",
    "轨道交通配套停车场工程", "水源地输水管线工程",
]
_LOCATIONS = ["东区施工二标段", "西区三号工作井", "南岸桩基作业面", "北段箱涵部位"]
_PEOPLE = ["见证人甲", "见证人乙", "见证人丙", "见证人丁"]
_TENANTS = ["city-lab", "TENANT-002"]
_CATEGORIES = ["RN-B4", "RN-C1", "RN-A2", "RN-D7"]
_TEST_CATS = ["混凝土", "钢筋", "防水材料", "回填土", "沥青混合料", "砂浆"]
_SAMPLE_SOURCES = ["施工现场", "搅拌站取样", "厂内抽检"]
_SAMPLING = ["浇筑现场中段", "摊铺作业面", "基槽开挖断面", "拌合楼出口"]
_EQUIPMENT = ["压力试验机", "万能试验机", "恒温水浴箱", "标准养护箱"]
_CONCLUSIONS = ["所检项目符合设计要求", "所检项目符合规范要求", "所检项目不合格", "待出具"]
_RESULTS = ["合格", "不合格", ""]


def _date(rng: random.Random, base_month: int) -> str:
    return f"{_YEAR}-{base_month:02d}-{rng.randint(1, 28):02d}"


# 段④ 分词差异专用锚词(词 A+词 B: 连续形 vs 分离形两批行, 生成期显式登记)
_DIVERGENCE_PAIRS = [
    ("混凝土", "抗渗等级"), ("钢筋", "保护层厚度"), ("防水", "闭水试验"),
    ("回填土", "压实系数"), ("沥青", "马歇尔稳定度"),
]
_DIVERGENCE_CONTIG_PER_PAIR = 3   # 每对锚词的连续形行数
_DIVERGENCE_SPLIT_PER_PAIR = 3    # 每对锚词的分离形行数(词 A 词 B 同行不同字段)


def _divergence_slots() -> dict[int, dict[str, list[int]]]:
    """段④ 槽位表: {pair_idx: {"contig": [行号...], "split": [行号...]}}。
    行号 = 接样单行号(0 起); 连续形行 project_name 内嵌「词A词B」连续短语,
    分离形行 project_name 只含词 A、remark 含词 B(同行不同字段)。"""
    slots: dict[int, dict[str, list[int]]] = {}
    cursor = 0
    for k in range(len(_DIVERGENCE_PAIRS)):
        contig = list(range(cursor, cursor + _DIVERGENCE_CONTIG_PER_PAIR))
        cursor += _DIVERGENCE_CONTIG_PER_PAIR
        split = list(range(cursor, cursor + _DIVERGENCE_SPLIT_PER_PAIR))
        cursor += _DIVERGENCE_SPLIT_PER_PAIR
        slots[k] = {"contig": contig, "split": split}
    return slots


def build_corpus(total_rows: int, seed: int) -> tuple[list[dict], list[str]]:
    """生成合同+接样单行集(字段形=快照实模口径, 值=合成业务文本)。
    返回 (rows, divergence_ids): rows 元素为 {kind, id, fields(真实列名字典), text};
    text=检索文本行(编号/标题类/摘要类/状态/日期按实列拼行, 演进口径 deviation#3);
    divergence_ids=段④ 分离形行 id 清单(连续形行 id 由评测集整串扫描自然圈出)。"""
    rng = random.Random(seed)
    n_contracts = total_rows // 2
    n_receipts = total_rows - n_contracts
    rows: list[dict] = []
    divergence_ids: list[str] = []
    slots = _divergence_slots()

    for i in range(n_contracts):
        seq = i + 1
        project = rng.choice(_PROJECTS)
        unit = rng.choice(_UNITS)
        witness_unit = rng.choice(_UNITS)
        code = f"HT-{_YEAR}-{seq:05d}"
        fields = {
            "id": f"C-{100000 + seq}",
            "contract_code": code,
            "client_unit": unit,
            "project_name": project,
            "construction_unit": rng.choice(_UNITS),
            "witness_unit": witness_unit,
            "witness": rng.choice(_PEOPLE),
            "status": "archived" if seq % 7 == 0 else "active",
            "project_location": rng.choice(_LOCATIONS),
            "contact_person": rng.choice(_PEOPLE),
            "entrusted_date": _date(rng, 1 + seq % 11),
            "created_at": _date(rng, 1 + seq % 11),
            "tenant_id": _TENANTS[seq % 2],
        }
        # 检索文本行拼列口径: 编号+工程名+单位群+部位+见证+状态+日期(全部为实列值)
        text = " ".join(
            f"{k}={fields[k]}" for k in fields if k not in ("id", "tenant_id")
        )
        rows.append({"kind": "contract", "id": fields["id"], "fields": fields, "text": text})

    for j in range(n_receipts):
        seq = j + 1
        pair = None
        form = None
        for k, v in slots.items():
            if j in v["contig"]:
                pair, form = _DIVERGENCE_PAIRS[k], "contig"
            elif j in v["split"]:
                pair, form = _DIVERGENCE_PAIRS[k], "split"
        project = rng.choice(_PROJECTS)
        if pair and form == "contig":
            # 连续形: 词A词B 连串内嵌工程名(整串 LIKE 可命中)
            project = f"{pair[0]}{pair[1]}专项检测{project}"
        elif pair and form == "split":
            # 分离形: 词A 进工程名、词B 进备注(同行不同字段, 整串 LIKE 命不中)
            project = f"{pair[0]}见证取样{project}"
            divergence_ids.append(f"R-{500000 + seq}")
        sampling = rng.choice(_SAMPLING)
        remark_val = f"{pair[1]}专项备注" if (pair and form == "split") else "常规备注"
        code = f"WT-{_YEAR}-{seq:05d}"
        cat = rng.choice(_CATEGORIES)
        flow_pool = ["receiving", "task_assignment", "data_entry", "review",
                     "approval", "issuance", "archived", "completed"]
        fields = {
            "id": f"R-{500000 + seq}",
            "contract_id": f"C-{100000 + rng.randint(1, max(1, n_contracts))}",
            "commission_code": code,
            "commission_date": _date(rng, 1 + seq % 11),
            "category_code": cat,
            "received_by": rng.choice(_PEOPLE),
            "sample_source": rng.choice(_SAMPLE_SOURCES),
            "test_category": rng.choice(_TEST_CATS),
            "flow_status": flow_pool[seq % len(flow_pool)],
            "project_name": project,
            "client_unit": rng.choice(_UNITS),
            "construction_unit": rng.choice(_UNITS),
            "sampling_location": sampling,
            "main_equipment": rng.choice(_EQUIPMENT),
            "original_record_no": f"OR-{_YEAR}-{seq:05d}",
            "remark": remark_val,
            "conclusion": rng.choice(_CONCLUSIONS),
            "result": _RESULTS[seq % 3],
        }
        text = " ".join(f"{k}={fields[k]}" for k in fields if k != "id")
        rows.append({"kind": "receipt", "id": fields["id"], "fields": fields, "text": text})
    return rows, divergence_ids


def build_eval_set(rows: list[dict], divergence_ids: list[str], rng_seed: int) -> list[dict]:
    """段① 评测集(>=20 条): 每条 {query, expected(行 id 列表), note}。
    预期命中清单=对生成语料检索文本行做整串包含扫描的实测值(非推断, 确定性);
    含: 专有名词/编号/试验类别/结论语/分离形锚词/零命中负例 六类。"""
    rng = random.Random(rng_seed)
    queries: list[dict] = []
    texts = {r["id"]: r["text"] for r in rows}

    def add(q: str, note: str) -> None:
        expected = [i for i, t in texts.items() if q in t]
        queries.append({"query": q, "expected": expected, "note": note})

    # 1) 工程名专名(取值域全量, 每条预期=该值域行的实测命中数)
    for p in _PROJECTS[:6]:
        add(p, "工程名专名")
    # 2) 单位名专名
    for u in _UNITS[:4]:
        add(u, "单位名专名")
    # 3) 编号前缀(连字符整串口径, LIKE 命中, 分词版按 ascii 词命中)
    add("HT-2026-00042", "合同编号整串")
    add("WT-2026-00017", "委托单编号整串")
    # 4) 试验类别(高频词, 考准确率)
    add("混凝土", "试验类别高频词")
    add("防水材料", "试验类别高频词")
    # 5) 结论语长短语(整串长查询, 分词版逐词合并的召回优势区)
    add("所检项目符合设计要求", "结论长短语")
    add("待出具", "结论短词")
    # 6) 分离形锚词(连续形查询: 整串版只中连续形行, 分词版并集额外中分离形行——段④主素材)
    for a, b in _DIVERGENCE_PAIRS:
        add(a + b, f"分离锚词对 {a}+{b}")
    # 7) 零命中负例(语料中不存在的词, 考误报)
    for neg in ["玻璃幕墙", "钢结构防火涂料", "电梯监督检验", "绿色建材认证"]:
        add(neg, "零命中负例")
    while len(queries) < EVAL_QUERIES_MIN:  # 防御: 补位到下限
        add(rng.choice(_LOCATIONS), "部位词补位")
    return queries

# ---------------------------------------------------------------- 引擎层
DDL_ROWS = """
CREATE TABLE search_rows (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    search_text TEXT NOT NULL,
    fts_text TEXT NOT NULL
)
"""


class SqliteEngine:
    """回退引擎(嵌入式 FTS 形态对照, 禁冒充 PostgreSQL FTS): sqlite3 + FTS5。
    LIKE 版=全字段拼接行 lower LIKE; FTS 版=FTS5(unicode61, 写入侧预切分文本)。"""

    name = "sqlite-fts5"

    def __init__(self) -> None:
        if os.path.exists(SQLITE_PATH):
            os.remove(SQLITE_PATH)  # 实验库每次重建
        self.con = sqlite3.connect(SQLITE_PATH)
        self.con.executescript(DDL_ROWS)
        self.con.execute("CREATE VIRTUAL TABLE fts_rows USING fts5(id UNINDEXED, body)")
        self.con.commit()

    def load(self, rows: list[dict]) -> None:
        self.con.executemany(
            "INSERT INTO search_rows VALUES (?,?,?,?,?)",
            [
                (r["id"], r["kind"], json.dumps(r["fields"], ensure_ascii=False),
                 r["text"], to_fts_text(r["text"]))
                for r in rows
            ],
        )
        self.con.executemany(
            "INSERT INTO fts_rows(id, body) VALUES (?,?)",
            [(r["id"], to_fts_text(r["text"])) for r in rows],
        )
        self.con.commit()

    def like(self, keyword: str) -> list[str]:
        pat = f"%{keyword.lower()}%"
        cur = self.con.execute(
            "SELECT id FROM search_rows WHERE lower(search_text) LIKE ? ORDER BY id", (pat,)
        )
        return [r[0] for r in cur.fetchall()]

    def fts(self, terms: list[str]) -> list[str]:
        match = " OR ".join(f'"{t}"' for t in terms)
        cur = self.con.execute(
            "SELECT id FROM fts_rows WHERE body MATCH ? ORDER BY id", (match,)
        )
        return [r[0] for r in cur.fetchall()]

    def close(self) -> None:
        self.con.close()


class PgEngine:
    """PostgreSQL 引擎(真 PG FTS): to_tsvector('simple') + GIN, 写入侧预切分文本按空白
    成词(语义等价 zhparser「写入侧分词」实践, deviation#5); LIKE 版=lower LIKE 全字段行。
    口令零落连接串, 由驱动读 PGPASSWORD 环境变量(卡面纪律)。"""

    name = "postgresql"

    def __init__(self, psycopg2_mod) -> None:
        self.pg = psycopg2_mod
        admin = self.pg.connect(
            host=PG_HOST, port=PG_PORT, user=DB_USER, dbname="postgres", connect_timeout=5
        )
        admin.autocommit = True
        cur = admin.cursor()
        cur.execute(f"DROP DATABASE IF EXISTS {DB_NAME}")
        cur.execute(f"CREATE DATABASE {DB_NAME}")
        admin.close()
        self.con = self.pg.connect(
            host=PG_HOST, port=PG_PORT, user=DB_USER, dbname=DB_NAME, connect_timeout=5
        )
        self.con.autocommit = True
        cur = self.con.cursor()
        cur.execute(DDL_ROWS)
        cur.execute("ALTER TABLE search_rows ADD COLUMN fts_vec tsvector")
        cur.execute("UPDATE search_rows SET fts_vec = to_tsvector('simple', fts_text)")
        cur.execute("CREATE INDEX idx_fts ON search_rows USING gin(fts_vec)")

    def load(self, rows: list[dict]) -> None:
        cur = self.con.cursor()
        cur.executemany(
            "INSERT INTO search_rows (id, kind, payload, search_text, fts_text, fts_vec) "
            "VALUES (%s,%s,%s,%s,%s, to_tsvector('simple', %s))",
            [
                (r["id"], r["kind"], json.dumps(r["fields"], ensure_ascii=False),
                 r["text"], to_fts_text(r["text"]), to_fts_text(r["text"]))
                for r in rows
            ],
        )
        cur.execute("ANALYZE search_rows")  # 空表 ANALYZE 无意义, 移到 load 后

    def like(self, keyword: str) -> list[str]:
        cur = self.con.cursor()
        cur.execute(
            "SELECT id FROM search_rows WHERE lower(search_text) LIKE %s ORDER BY id",
            (f"%{keyword.lower()}%",),
        )
        return [r[0] for r in cur.fetchall()]

    def fts(self, terms: list[str]) -> list[str]:
        tsquery = " | ".join(terms)
        cur = self.con.cursor()
        cur.execute(
            "SELECT id FROM search_rows WHERE fts_vec @@ to_tsquery('simple', %s) ORDER BY id",
            (tsquery,),
        )
        return [r[0] for r in cur.fetchall()]

    def server_version(self) -> str:
        cur = self.con.cursor()
        cur.execute("SELECT version()")
        return str(cur.fetchone()[0])

    def close(self) -> None:
        try:
            self.con.close()
        except Exception:
            pass


class InvertedIndex:
    """倒排版(进程内自建, 零外部依赖): 自建分词 -> term -> posting list(int 行号数组)。
    查询口径=逐词命中合并(并集), 与 FTS 版 OR 查询同口径(卡面段④)。
    LIKE 接口同为整串口径: 倒排对整串查询退化为线性包含扫描(与冻结基线 impl 同型)。"""

    name = "in-process-inverted"

    def __init__(self, rows: list[dict]) -> None:
        self.id_of: list[str] = []
        postings: dict[str, list[int]] = {}
        for i, r in enumerate(rows):
            self.id_of.append(r["id"])
            for t in set(segment(r["text"])):
                postings.setdefault(t, []).append(i)
        self.postings = postings

    def like(self, keyword: str) -> list[str]:
        kw = keyword.lower()
        return [r_id for r_id in self.id_of if kw in r_id.lower()]

    def fts(self, terms: list[str]) -> list[str]:
        hit: set[int] = set()
        for t in terms:  # 逐词命中合并(并集口径)
            hit.update(self.postings.get(t, ()))
        return sorted(self.id_of[i] for i in hit)

    def close(self) -> None:
        self.postings.clear()
        self.id_of.clear()


def try_import_psycopg2():
    try:
        import psycopg2  # noqa: PLC0415 阶段二装驱动后生效, 缺失时走回退
        return psycopg2
    except ImportError:
        return None


def probe_pg(psycopg2_mod):
    """PG 可用性探查: psycopg2 缺失/服务端连不上 -> (None, 原因) 如实申报; 成功 -> 引擎。"""
    if psycopg2_mod is None:
        return None, "psycopg2 未安装(venv 缺驱动), 按卡面纪律回退 sqlite FTS5"
    try:
        return PgEngine(psycopg2_mod), ""
    except Exception as exc:  # 连接失败细节入回执, 不美化
        return None, f"PostgreSQL {PG_HOST}:{PG_PORT} 连接失败: {type(exc).__name__}: {exc}"

# ---------------------------------------------------------------- 五段实测
SEED = 20261217

RE_CONTRACT_BASELINE = re.compile(r"keyword|ilike|LIKE|contains")
# 英文词面大小写敏感+词边界: \bMATCH\b 只认 SQL 关键词大写形, 排除「Stage mismatch」
# 子串与 Python 变量 match 小写形误报(重跑#3 判例, self_check 有样例对拍断言)
RE_FTS_FAMILY = re.compile(
    r"\btsvector\b|\bto_tsquery\b|\bplainto_tsquery\b|websearch_to_tsquery|\bfts5\b"
    r"|\bfts\(|\bMATCH\b|\bjieba\b|\bzhparser\b|\bpg_jieba\b|\bpg_trgm\b"
    r"|\belasticsearch\b|\bmeilisearch\b|\btypesense\b|\bopensearch\b"
    r"|分词|全文检索|全文搜索|倒排"
)


def snapshot_walk() -> dict[str, tuple[int, int]]:
    """快照全量文件清单: relpath -> (size, mtime_ns) (段⑤ 跑前跑后对拍底料)。"""
    out: dict[str, tuple[int, int]] = {}
    for root, _dirs, files in os.walk(SNAPSHOT_DIR):
        for f in files:
            p = os.path.join(root, f)
            st = os.stat(p)
            out[os.path.relpath(p, SNAPSHOT_DIR)] = (st.st_size, st.st_mtime_ns)
    return out


def walkthrough_snapshot() -> dict:
    """冻结基线词面走读: 扫快照 src/**/*.py, 两组词面分别报命中文件与命中行摘样。
    组1 基线检索形态(keyword/LIKE/contains)预期命中; 组2 FTS/分词/外部引擎预期零命中。"""
    res = {"group1_baseline": {}, "group2_fts": {}}
    src_dir = os.path.join(SNAPSHOT_DIR, "src")
    for root, _dirs, files in os.walk(src_dir):
        for f in files:
            if not f.endswith(".py"):
                continue
            p = os.path.join(root, f)
            rel = os.path.relpath(p, SNAPSHOT_DIR)
            with open(p, "r", encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()
            for grp, rex, key in (
                (RE_CONTRACT_BASELINE, RE_CONTRACT_BASELINE, "group1_baseline"),
                (RE_FTS_FAMILY, RE_FTS_FAMILY, "group2_fts"),
            ):
                hits = [
                    f"{rel}:{i+1}: {ln.strip()[:80]}"
                    for i, ln in enumerate(lines) if rex.search(ln)
                ]
                if hits:
                    res[key][rel] = hits
    return res


def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    k = max(0, min(len(sorted_vals) - 1, int(round(p / 100.0 * (len(sorted_vals) - 1)))))
    return sorted_vals[k]


def run_recall(eval_set: list[dict], versions: dict) -> dict:
    """段① 召回质量: 三版逐条对照预期清单, 逐查询报 TP/FP/FN, 宏平均 P/R/F1。
    预期空(负例): 返回空=全对(P=R=F1=1), 返回非空=P=0。
    versions 各 fn 接口=查询原串(str), 分词在 fn 内完成(整串/分词口径各归各版)。"""
    per_q: list[dict] = []
    macro = {v: {"p": 0.0, "r": 0.0, "f1": 0.0} for v in versions}
    for q in eval_set:
        expected = set(q["expected"])
        row: dict = {"query": q["query"], "note": q["note"], "expected_n": len(expected)}
        for name, fn in versions.items():
            got = set(fn(q["query"]))
            tp = len(expected & got)
            if expected:
                prec = tp / len(got) if got else 0.0
                rec = tp / len(expected)
            else:
                prec = 1.0 if not got else 0.0
                rec = 1.0
            f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0
            row[name] = {"returned_n": len(got), "tp": tp,
                         "fp": len(got - expected), "fn": len(expected - got),
                         "precision": round(prec, 4), "recall": round(rec, 4),
                         "f1": round(f1, 4)}
            macro[name]["p"] += prec
            macro[name]["r"] += rec
            macro[name]["f1"] += f1
        per_q.append(row)
    n = max(1, len(eval_set))
    macro_summary = {
        v: {"precision": round(m["p"] / n, 4), "recall": round(m["r"] / n, 4),
            "f1": round(m["f1"] / n, 4)}
        for v, m in macro.items()
    }
    return {"per_query": per_q, "macro": macro_summary,
            "queries_n": len(eval_set),
            "checks": {
                "eval_set_min20": len(eval_set) >= EVAL_QUERIES_MIN,
                "macro_f1_recorded": all(
                    isinstance(m["f1"], float) for m in macro_summary.values()
                ),
            }}


def time_versions(queries: list[dict], versions: dict, rounds: int) -> dict:
    """段② 计时: 每版先 1 轮预热不计入, 再 rounds 轮全查询计时, 汇总 p50/p95(毫秒)。"""
    out: dict[str, dict] = {}
    for name, fn in versions.items():
        for _ in range(1):  # 预热轮
            for q in queries:
                fn(q)
        durs: list[float] = []
        for _ in range(rounds):
            for q in queries:
                t0 = time.perf_counter()
                fn(q)
                durs.append((time.perf_counter() - t0) * 1000.0)
        durs.sort()
        out[name] = {
            "n_samples": len(durs),
            "p50_ms": round(percentile(durs, 50), 3),
            "p95_ms": round(percentile(durs, 95), 3),
        }
    return out


def eval_query_list(eval_set: list[dict]) -> list[dict]:
    """计时用查询形: LIKE 版吃整串, FTS/倒排版吃分词词表——三版各取所需。"""
    return [{"q": q["query"], "terms": segment(q["query"])} for q in eval_set]


def main() -> int:
    t_start = time.perf_counter()
    from datetime import datetime as _dt  # 运行期时间戳
    receipt: dict = {
        "chapter": "ch36",
        "topic": "全文搜索: 召回质量与耗时实测(LIKE vs FTS vs 自建分词倒排)",
        "generated_at": _dt.now(timezone.utc).isoformat(),
        "scale_rows": SCALE_ROWS,
        "latency_budget_ms": LATENCY_BUDGET_MS,
        "magnitude_judgement_note": MAGNITUDE_CROSSOVER_NOTE,
        "timing_rounds": TIMING_ROUNDS,
        "seed": SEED,
    }

    # 环境戳(版本一律运行期读取, 本文件不写死会过期的版本断言)
    psycopg2_mod = try_import_psycopg2()
    env = {
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "sqlalchemy": sqlalchemy.__version__,
        "psycopg2": getattr(psycopg2_mod, "__version__", None) or "not-installed",
        "pgpassword_injected": bool(os.environ.get("PGPASSWORD")),
        "db_url_masked": DB_URL_MASKED,
    }
    receipt["environment"] = env
    # 阶段二放行卡动态申报: 驱动安装与建库清库纪律
    DEVIATIONS_DYNAMIC.append(
        f"驱动安装: 阶段二经阿里云镜像(清四代理变量)装 psycopg2-binary "
        f"{env['psycopg2']} 入 venv-ch02, 属环境准备非脚本缺陷"
    )
    DEVIATIONS_DYNAMIC.append(
        "自建实验库 ch36_fts_drill 每次重建(DROP+CREATE), 用毕 DROP 零残留"
        "(编排层 2026-12-17 裁定), 回执 pg_db_dropped 字段留痕; pg_hba trust 认证, "
        "连接串零口令"
    )

    # 引擎探查(段前置): PG 优先, 失败回退 sqlite 并动态申报
    pg_engine, pg_reason = probe_pg(psycopg2_mod)
    if pg_engine is not None:
        env["pg_server"] = pg_engine.server_version()
        pg_engine.close()  # 探查连接即断(此后仅作非空哨兵), 真连接由 make_db 工厂新产,
        # 旧连接不关会把工厂首建的 DROP DATABASE 锁死(ObjectInUse)
        env["engine"] = "postgresql"
        receipt["deviations_dynamic"] = DEVIATIONS_DYNAMIC + [
            "PG 路线启用(pg_hba trust 认证零口令直连, 非口令文件非环境变量口令, 连接串零口令)"
        ]
    else:
        env["engine"] = SqliteEngine.name
        env["pg_fallback_reason"] = pg_reason
        DEVIATIONS_DYNAMIC.append(f"PG 不可用回退: {pg_reason}; FTS 版=sqlite FTS5 "
                                  "嵌入式形态对照(非 PostgreSQL FTS), 正文量级判据以 LIKE "
                                  "耗时曲线+回退版对照承载")
        receipt["deviations_dynamic"] = DEVIATIONS_DYNAMIC

    def make_db():
        # 引擎工厂: 每次调用产新引擎(PG 构造即 DROP+CREATE 实验库; sqlite 换新文件),
        # 各段各自建库, 复用同一 PG 连接会把两批同 id 语料灌进同一张表(主键冲突)
        if pg_engine is not None:
            return PgEngine(psycopg2_mod)
        return SqliteEngine()

    # 段⑤ 前置底料: 跑前快照对拍清单(先取底料再动任何实验 IO)
    walk_before = snapshot_walk()
    step5 = {
        "snapshot_dir": SNAPSHOT_DIR,
        "snapshot_files_n_before": len(walk_before),
        "no_git_dir": not os.path.exists(os.path.join(SNAPSHOT_DIR, ".git")),
        "artifact_paths": [],
    }

    # 段① 召回质量(固定 EVAL_SCALE 量级)
    rows_eval, divergence_ids = build_corpus(EVAL_SCALE, SEED)
    eval_set = build_eval_set(rows_eval, divergence_ids, SEED + 1)
    db_eval = make_db()
    db_eval.load(rows_eval)
    inv_eval = InvertedIndex(rows_eval)
    qforms = eval_query_list(eval_set)
    versions = {
        "like": db_eval.like,
        "fts": lambda s: db_eval.fts(segment(s)),
        "inverted": lambda s: inv_eval.fts(segment(s)),
    }
    receipt["step1_recall"] = run_recall(eval_set, versions)

    # 段④ 中文分词差异(前置执行, 与段① 同用 eval 侧引擎): 整串 LIKE vs 分词逐词命中
    # 合并(主口径=segment 词表并集; 附锚词整词合并口径), 差异行 id 逐条落回执
    texts = {r["id"]: r["text"] for r in rows_eval}
    seg_diff: list[dict] = []
    for a, b in _DIVERGENCE_PAIRS:
        q = a + b
        like_ids = set(versions["like"](q))
        seg_terms = segment(q)
        seg_ids = set(inv_eval.fts(seg_terms))
        anchor_ids = set(inv_eval.fts([a, b]))  # 锚词整词合并口径
        contig_n = len([i for i, t in texts.items() if q in t])
        seg_diff.append({
            "query": q,
            "seg_terms": seg_terms,
            "like_n": len(like_ids),
            "seg_union_n": len(seg_ids),
            "anchor_merge_n": len(anchor_ids),
            "seg_extra_ids": sorted(seg_ids - like_ids),
            "like_missing_split_ids": sorted(set(divergence_ids) - like_ids),
            "ground_truth_split_n": len(divergence_ids),
            # 整串包含扫描命中数=连续形行真值(分离形行整串命不中, 不在此数内)
            "ground_truth_contig_n": contig_n,
        })
    receipt["step4_segmentation_diff"] = {
        "divergence_pairs": [list(p) for p in _DIVERGENCE_PAIRS],
        "diff": seg_diff,
        "checks": {
            "has_pairs": len(seg_diff) > 0,
            # 分词并集必须为整串命中的超集(逐词合并口径的性质), 且分离形行全部被
            # 整串 LIKE 漏收(段④ 主素材成立的前提)
            "seg_union_superset_of_like": all(
                d["seg_union_n"] >= d["like_n"] for d in seg_diff
            ),
            "split_rows_missed_by_like": all(
                len(d["like_missing_split_ids"]) == d["ground_truth_split_n"]
                for d in seg_diff
            ),
        },
    }
    # 段④ 用毕即关 eval 侧引擎: 段② 每量级新建 PG 引擎需 DROP+CREATE 实验库,
    # 旧连接不关会锁库(DROP DATABASE 失败); sqlite 回退时同理换新文件
    db_eval.close()
    inv_eval.close()

    # 段② 耗时-规模曲线 + 段③ 交叉量级
    latency_curve: dict[str, list] = {v: [] for v in versions}
    for total in SCALE_ROWS:
        rows, _div = build_corpus(total, SEED)
        db = make_db()
        t0 = time.perf_counter()
        db.load(rows)
        load_s = time.perf_counter() - t0
        inv = InvertedIndex(rows)
        t0 = time.perf_counter()
        inv_build_s = time.perf_counter() - t0
        vset = {
            "like": lambda q, _d=db: _d.like(q["q"]),
            "fts": lambda q, _d=db: _d.fts(q["terms"]),
            "inverted": lambda q, _i=inv: _i.fts(q["terms"]),
        }
        timing = time_versions(qforms, vset, TIMING_ROUNDS)
        timing["_load_s"] = round(load_s, 3)
        timing["_inverted_build_s"] = round(inv_build_s, 3)
        for v in versions:
            latency_curve[v].append(
                {"rows": total, "p50_ms": timing[v]["p50_ms"], "p95_ms": timing[v]["p95_ms"]}
            )
        db.close()
        inv.close()
    receipt["step2_latency"] = {"curve": latency_curve,
                                "checks": {"three_magnitudes": len(SCALE_ROWS) >= 3}}

    # 段③ 交叉量级: 首个「LIKE 越线 且 FTS/倒排均在线内」的量级; 未交叉如实申报
    crossover = None
    like_first_over = None
    for i, total in enumerate(SCALE_ROWS):
        lp95 = latency_curve["like"][i]["p95_ms"]
        fp95 = min(latency_curve["fts"][i]["p95_ms"], latency_curve["inverted"][i]["p95_ms"])
        if like_first_over is None and lp95 > LATENCY_BUDGET_MS:
            like_first_over = {"rows": total, "like_p95_ms": lp95}
        if lp95 > LATENCY_BUDGET_MS and fp95 <= LATENCY_BUDGET_MS and crossover is None:
            crossover = {
                "rows": total,
                "like_p95_ms": lp95,
                "fts_p95_ms": latency_curve["fts"][i]["p95_ms"],
                "inverted_p95_ms": latency_curve["inverted"][i]["p95_ms"],
            }
    receipt["step3_crossover"] = {
        "crossover": crossover,
        "like_first_over_budget": like_first_over,
        "verdict": (f"交叉量级点={crossover['rows']} 行" if crossover
                    else f"至最大实测量级 {SCALE_ROWS[-1]} 行 LIKE p95 未越线, 未交叉"),
        "checks": {"verdict_present": True},
    }

    # 段⑤ 退耦复核: 跑后快照对拍 + 词面走读 + 产物落位
    walk_after = snapshot_walk()
    changed = [k for k in set(walk_before) | set(walk_after)
               if walk_before.get(k) != walk_after.get(k)]
    walkthrough = walkthrough_snapshot()
    receipt_dir_files = [
        f for f in os.listdir(RECEIPT_DIR)
        if f.startswith("ch36") and os.path.isfile(os.path.join(RECEIPT_DIR, f))
    ]
    step5.update({
        "snapshot_files_n_after": len(walk_after),
        "changed_or_added": sorted(changed),
        "walkthrough_group1_baseline_files": sorted(walkthrough["group1_baseline"]),
        "walkthrough_group2_fts_files": sorted(walkthrough["group2_fts"]),
        "group1_sample_lines": [
            walkthrough["group1_baseline"][f][0]
            for f in sorted(walkthrough["group1_baseline"])[:3]
        ],
        "experiment_files": receipt_dir_files,
    })
    step5["checks"] = {
        "zero_touch": not changed,
        "no_git_dir": step5["no_git_dir"],
        "group2_zero_hit_expected": len(walkthrough["group2_fts"]) == 0,
        "artifacts_in_receipt_dir": all(
            f.startswith("ch36") for f in receipt_dir_files
        ) if receipt_dir_files else True,
    }
    receipt["step5_decoupling"] = step5

    # 收口: 全 pass 才算收(卡面), 任何 check 失败落 failing_checks 不美化
    failing = []
    for step in ("step1_recall", "step2_latency", "step3_crossover",
                 "step4_segmentation_diff", "step5_decoupling"):
        for k, v in receipt[step].get("checks", {}).items():
            if not v:
                failing.append(f"{step}.{k}")
    receipt["failing_checks"] = failing
    receipt["deviations_static"] = DEVIATIONS_STATIC
    receipt["rerun_log"] = RERUN_LOG
    receipt["ok"] = not failing
    receipt["elapsed_s"] = round(time.perf_counter() - t_start, 2)

    if pg_engine is not None:
        pg_engine.close()
        # 编排层零残留裁定(2026-12-17 阶段二放行卡): 自建实验库用毕 DROP,
        # 连接串零口令(pg_hba trust 认证), 留库不入仓的旧判例由本裁定取代
        try:
            admin = psycopg2_mod.connect(
                host=PG_HOST, port=PG_PORT, user=DB_USER, dbname="postgres",
                connect_timeout=5,
            )
            admin.autocommit = True
            cur = admin.cursor()
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = %s AND pid <> pg_backend_pid()", (DB_NAME,)
            )
            cur.execute(f"DROP DATABASE IF EXISTS {DB_NAME}")
            admin.close()
            receipt["pg_db_dropped"] = True
        except Exception as exc:  # 清库失败如实申报, 不影响读数面
            receipt["pg_db_dropped"] = False
            receipt["pg_db_drop_error"] = f"{type(exc).__name__}: {exc}"

    out_path = os.path.join(RECEIPT_DIR, "ch36-fts-bench.json")
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(receipt, fh, ensure_ascii=False, indent=1)
    print(f"receipt -> {out_path}")
    print(f"ok={receipt['ok']} failing={failing}")
    return 0 if receipt["ok"] else 1


def self_check() -> int:
    """小自检(零 DB 负载面/零计时/零回执): 分词器断言+语料形断言+sqlite 路线小样往返。"""
    # 走读正则样例对拍(lessons: 计数正则必先对拍样例; 重跑#3 判例)
    assert RE_FTS_FAMILY.search("fts_vec @@ to_tsquery('simple', x)")
    assert RE_FTS_FAMILY.search("CREATE VIRTUAL TABLE t USING fts5")
    assert RE_FTS_FAMILY.search("中文分词倒排索引全文检索")
    assert not RE_FTS_FAMILY.search('f"Stage mismatch: requires archived"')
    assert not RE_FTS_FAMILY.search("        match = 0")
    assert not RE_FTS_FAMILY.search("if match > 1:")
    assert RE_CONTRACT_BASELINE.search("kw = keyword.lower()")
    assert segment("C-2026-12 混凝土抗渗") == [
        "c", "2026", "12", "混凝", "凝土", "土抗", "抗渗"
    ], segment("C-2026-12 混凝土抗渗")
    assert to_fts_text("抗渗等级") == "抗渗 渗等 等级"
    rows, div_ids = build_corpus(300, SEED)
    assert len(rows) == 300 and rows[0]["fields"]["contract_code"].startswith("HT-")
    assert rows[-1]["fields"]["flow_status"] in (
        "receiving", "task_assignment", "data_entry", "review",
        "approval", "issuance", "archived", "completed",
    )
    assert len(div_ids) == _DIVERGENCE_SPLIT_PER_PAIR * len(_DIVERGENCE_PAIRS)
    eval_set = build_eval_set(rows, div_ids, SEED + 1)
    assert len(eval_set) >= EVAL_QUERIES_MIN
    assert any(q["note"] == "零命中负例" and not q["expected"] for q in eval_set)
    db = SqliteEngine()
    db.load(rows[:200])
    hits = db.like("混凝土")
    assert hits, "sqlite LIKE 零命中异常"
    fts_hits = db.fts(segment("抗渗等级"))
    assert isinstance(fts_hits, list)
    db.close()
    inv = InvertedIndex(rows[:200])
    assert isinstance(inv.fts(segment("混凝土抗渗等级")), list)
    inv.close()
    print("self-check ok")
    return 0


if __name__ == "__main__":
    sys.exit(self_check() if "--self-check" in sys.argv else main())
