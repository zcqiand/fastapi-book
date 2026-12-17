# -*- coding: utf-8 -*-
# 用途: ch37《高可用与故障演练》实测臂五段(超时治理/熔断器/降级路径/故障注入演练/退耦复核)——
#   (1) 超时治理: 下游调用超时预算阶梯实测——无预算 vs 200/100/50ms 逐级收紧; 下游卡死
#       (HUNG 形)时逐档报上游并发占用峰值/占用时长/请求失败面(超时失败数/观察窗未决数)
#   (2) 熔断器: 滑动窗口错误率阈值实测——closed→open→(half-open 试探失败回开)→half-open→
#       closed 三态逐态报(开阈值命中调用序号/开断期被拦请求数/下游命中冻结/恢复耗时)
#   (3) 降级路径: 下游不可用时两类回退形态实测(三类择二口径)——会话缓存回退 + 只读副本
#       回退, 报回退成功率与响应差异(新鲜度 age/lag、token 版本滞后、响应形差异)
#   (4) 故障注入演练: 按预案脚本注入(延迟注入+异常抛出两形, 满足卡面「三形至少二」),
#       报「注入→检测→熔断/降级生效→恢复」全链时间线与预案 m1-m4 逐项命中
#   (5) 退耦复核: 快照零触碰对拍(saas 有 .git 跑 git status --porcelain + HEAD 双对拍;
#       lab 纯文件快照全量 size/mtime_ns 对拍)+ 冻结基线业务码词面走读(熔断/降级/
#       超时治理三组零命中预期, 如实申报; bare timeout 只作参考计数不入治理组)
# 输入: 案例快照(只读零触碰): _work/checkouts/saas-ch10(M01.F04 失败锁定形取自
#       impl/auth_impl.py L38-67 + impl/errors.py 错误契约)与
#       _work/checkouts/_e2e/lab(/health 探活形取自 src/.../app.py L157-161);
#       被演练服务=进程内模拟(auth 网关上游 → 身份平台下游), 字段形取自快照、值合成
#       (已申报); 全程进程内 asyncio 零 socket 零端口绑定
# Output: 同目录 ch37-drill-bench.json(五段 steps 逐段读数+全链时间线+环境戳+
#         deviation 全申报+overall_pass); 阶段一仅落脚本不跑批
# 是否确定性: 注入时序/请求序/窗口参数全部常量驱动; 状态迁移判定/零触碰对拍/词面走读/
#             预案命中/自检样例对拍确定; 各档占用与恢复耗时为实测读数(time.perf_counter,
#             如实申报不虚构, 受宿主机负载影响)
# 复用提示: 换预算阶梯/窗口参数/并发度/注入时序改顶部常量即可复跑; 复跑命令 =
#           _work/venv-ch02/Scripts/python.exe 本文件 [--self-check]
#           (--self-check=零实验零落盘小自检: 词面正则样例对拍+快照在位性)
import asyncio
import json
import os
import platform
import re
import subprocess
import sys
import time
from collections import deque
from datetime import datetime, timezone

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(RECEIPT_DIR))  # output/xr-know-026
WORK_DIR = os.path.join(PROJECT_ROOT, "_work")
SAAS_SNAPSHOT = os.path.join(WORK_DIR, "checkouts", "saas-ch10")
LAB_SNAPSHOT = os.path.join(WORK_DIR, "checkouts", "_e2e", "lab")
OUTPUT_PATH = os.path.join(RECEIPT_DIR, "ch37-drill-bench.json")

# ---- 段① 超时治理阶梯(卡面: 200/100/50 毫秒级, 取实际量测) ----
TIMEOUT_BUDGETS_MS = [None, 200.0, 100.0, 50.0]
T_CONCURRENCY = 20           # 每档并发请求数
T_OBSERVE_SECONDS = 2.0      # 无预算档占用观察窗(窗内未决请求计 unresolved, 窗后取消)
T_DOWN_HANG_SECONDS = 30.0   # 下游卡死形挂起时长(须大于观察窗与全部预算档)
T_BUDGET_SLACK_MS = 150.0    # 预算档清空判定余量(asyncio 调度噪声)

# ---- 段② 熔断器(滑动窗口错误率) ----
BR_WINDOW_SIZE = 10
BR_MIN_REQUESTS = 5
BR_ERROR_RATE_THRESHOLD = 0.5
BR_OPEN_COOLDOWN_S = 1.0
BR_HALF_OPEN_PROBES = 2
B_HEALTHY_CALLS = 8          # phase1 健康基线调用数(先灌成功样本)
B_ERROR_CALLS_MAX = 30       # phase2 注错调用上限(熔断提前 open 则自然 blocked 到循环尾)

# ---- 段③ 降级路径 ----
F_PER_FORM = 15              # 每类回退形态请求数(缓存形/副本形各 15)
REPLICA_SYNC_INTERVAL_S = 0.05  # 副本同步周期(演练压缩形, 真实为秒级; deviation 申报)

# ---- 段④ 故障注入预案参数 ----
D_BASELINE_PROBES = 3        # m1 基线 /health 探活次数
D_DELAY_MS = 300.0           # m2 延迟注入幅度
D_DELAY_CALLS = 6            # m2 延迟注入窗=连续 6 次调用(窗后清除)
D_ERROR_CALLS_MAX = 30       # m3 异常注入调用上限(开断+被拦+回退生效即提前收)
D_RECOVER_DEADLINE_S = 10.0  # m4 恢复判定时限

# 重跑台账(阶段二如实追加; 修脚本只许本件)
RERUN_LOG: list[str] = [
    "重跑#1(--self-check 拦截, 未进全量): 熔断组英文词面大小写敏感漏计——样例 "
    "'the Breaker opened' 预期 1 实得 0(\\bbreaker\\b 不匹配大写 B); 修=[Cc]ircuit[-_ ]?"
    "[Bb]reaker|\\b[Bb]reaker\\b(保留大小写敏感收敛误报, 只放开首字母大写形); "
    "lessons「计数正则必先对拍样例」ch36 重跑#3 同源再证",
    "重跑#2(全量首跑段③ fail, overall exit 2): 副本停刷机制 check 假——DOWN 形故障"
    "路径 raise 前零让渡, 事件循环整窗调度不到副本同步任务, replica_sync_skipped 恒 0"
    "(工艺伪象非真实读数); 修=DOWN 拒绝前 sleep(5ms) 让渡(兼作故障检出时延模拟); "
    "同跑段⑤降级组 10 命中查实=lab auth_impl.py 注释/docstring 层「失败降级 name="
    "tenantId」类 best-effort 字段回退词面+家族记忆陷阱名, 非熔断/降级治理实装, "
    "如实申报且不动正则(收敛即美化); 修=hit 落原文行 80 字留证",
    "重跑#3(非故障, 形态对齐): 编排层裁定回执形态对齐 ch36-fts-bench.json——补 ok 键"
    "(=overall_pass 同值), 五段读数零变化",
]

# 静态 deviation(设计即申报; 阶段二按实跑再追加动态项)
DEVIATIONS_STATIC = [
    "被演练服务为进程内模拟: 路由形(/health 匿名 200 纯探针无 body)取自 lab app.py "
    "L157-161; 失败锁定形(LOCKOUT_THRESHOLD=5/LOCKOUT_MINUTES=15/failed_attempts/"
    "locked_until/401 INVALID_CREDENTIALS {code,message}/423 锁定空体)取自 saas "
    "auth_impl.py L38-67 与 errors.py; 用户库凭据与 token 值为合成, 值域非生产数据",
    "全程进程内 asyncio 模拟, 零 socket 零端口绑定: 端口纪律(63xx 高位, ch34 判例 6391 "
    "口径)本件未触发; 若后续需 socket 化改用 6391+ 高位",
    "「上游线程占用」在 asyncio 形态下以「并发在途请求占用的 worker 槽位(在途计数)/峰值/"
    "清空时延」承载; 进程内模拟不等价真实线程池阻塞与连接池耗尽, 量纲差异如实申报",
    "超时与熔断的记账口径: 超时预算拦截在熔断器外层, 预算超时不计入熔断错误率窗口 "
    "(熔断只对下游真实失败/异常记账); 真实系统两种口径都存在, 本章实验取前者并申报",
    "降级路径择二(卡面三类择二口径): 会话缓存回退+只读副本回退两形实跑; 默认值回退形"
    "仅在章文设计中说明, 不在本件实测",
    "注入形态择二(卡面三形至少二): 延迟注入+异常抛出实跑; 「进程级不可用」以下游 "
    "DOWN 模式(立即拒绝)模拟承载, 非真实进程 kill, 申报差异",
    "真实时长演练压缩: 副本同步周期取 50ms(真实为秒级); M01.F04 锁定解锁窗(15 分钟)"
    "不实测等待(锁定语义按快照口径实现, 演练不触发解锁路径)",
    "词面走读范围=两快照 src 树业务码(.py, 排除 .venv/.git/__pycache__); 超时治理组限"
    "「治理形词面」(超时预算/超时治理/timeout budget), bare timeout 只作参考计数不入组"
    "(冻结基线合法存在 http client timeout 形, 与治理概念不同层)",
    "计时读数受宿主机负载影响, 各档耗时/恢复耗时为实测值不虚构; 预算档清空判定含 "
    f"{T_BUDGET_SLACK_MS:.0f}ms 调度余量",
]
DEVIATIONS_DYNAMIC: list[str] = []  # 运行期追加(异常读数/预案未命中等, 如实申报)

# ---------------------------------------------------------------- 快照形提取(只读引用, 零触碰)
# M01.F04 失败锁定形 — saas-ch10/src/saas_identity_platform_fastapi/impl/auth_impl.py:
#   L38-39 LOCKOUT_THRESHOLD=5 / LOCKOUT_MINUTES=15; L52-55 锁定窗检查(未过期→423);
#   L57-63 错密码 failed_attempts+1, 达 LOCKOUT_THRESHOLD 即锁 LOCKOUT_MINUTES;
#   L65-68 成功复位 failed_attempts=0 / locked_until=None
# 错误契约 — saas-ch10/src/saas_identity_platform_fastapi/impl/errors.py:
#   ErrorResponse {code,message}; 401 INVALID_CREDENTIALS; LockedAccountError 423 空体
# /health 探活形 — lab/src/lab_management_system_fastapi/app.py L157-161:
#   匿名 GET /health, include_in_schema=False, 200 纯探针无 body
HEALTH_ROUTE = "/health"
LOCKOUT_THRESHOLD = 5
LOCKOUT_MINUTES = 15
LOGIN_EXPIRES_IN = 3600  # auth_impl.py L41 家族口径字面

# ---------------------------------------------------------------- 词面走读组(lessons: 计数正则必先对拍样例)
WORD_GROUPS = {
    "熔断组": re.compile(r"熔断|[Cc]ircuit[-_ ]?[Bb]reaker|\b[Bb]reaker\b"),
    "降级组": re.compile(r"降级|degrade|degradation|failover|fallback"),
    "超时治理组": re.compile(r"超时预算|超时治理|timeout[_ ]budget"),
}
WORD_GROUP_TIMEOUT_REF = re.compile(r"\btimeout\b", re.IGNORECASE)  # 参考计数, 不入治理组

WALKTHROUGH_SCOPE_NOTE = (
    "词面走读范围=两快照 src 树业务码(.py, 排除 .venv/.git/__pycache__); "
    "超时治理组限治理形词面, bare timeout 只作参考计数不入组"
)

# (样例行, {组名: 预期命中数}) —— 上线前逐条断言, 预期不符即自检 FAIL
SELF_CHECK_SAMPLES = [
    ("熔断器三态迁移", {"熔断组": 1}),
    ("see circuit_breaker.py", {"熔断组": 1}),
    ("the Breaker opened at t=3", {"熔断组": 1}),
    ("降级路径回退读", {"降级组": 1}),
    ("fallback_cache 命中", {"降级组": 1}),
    ("failover to replica", {"降级组": 1}),
    ("超时预算 200ms", {"超时治理组": 1}),
    ("timeout=30  # http client 超时(参考计数, 非治理词面)", {}),
]
SELF_CHECK_TIMEOUT_REF_EXPECT = 1  # 最后一条样例 bare timeout 参考计数预期


def self_check() -> bool:
    """零实验零落盘小自检: 词面正则样例对拍 + 快照在位性(仅路径存在性)。"""
    ok = True
    for line, expect in SELF_CHECK_SAMPLES:
        got = {}
        for name, rx in WORD_GROUPS.items():
            n = len(rx.findall(line))
            if n:
                got[name] = n
        if got != expect:
            print(f"[self-check] 词面样例不匹配: {line!r} 预期 {expect} 实得 {got}")
            ok = False
    ref = len(WORD_GROUP_TIMEOUT_REF.findall(SELF_CHECK_SAMPLES[-1][0]))
    if ref != SELF_CHECK_TIMEOUT_REF_EXPECT:
        print(f"[self-check] bare timeout 参考计数不符: 预期 {SELF_CHECK_TIMEOUT_REF_EXPECT} 实得 {ref}")
        ok = False
    for p in (SAAS_SNAPSHOT, LAB_SNAPSHOT):
        if not os.path.isdir(p):
            print(f"[self-check] 快照目录缺失: {p}")
            ok = False
    print("[self-check] PASS" if ok else "[self-check] FAIL")
    return ok


# ---------------------------------------------------------------- 演练基建
class Timeline:
    """演练全链时间线: 统一 perf_counter 时基, 事件以相对起点 ms 落账。"""

    def __init__(self) -> None:
        self.t0 = time.perf_counter()
        self.events: list[dict] = []

    def now(self) -> float:
        return time.perf_counter()

    def add(self, event: str, **extra) -> None:
        t_ms = (time.perf_counter() - self.t0) * 1000.0
        self.events.append({"t_ms": round(t_ms, 2), "event": event, **extra})


class DownstreamMode:
    OK = "ok"
    DELAY = "delay"   # 延迟注入形(extra_delay_ms, 业务语义不受影响)
    HUNG = "hung"     # 卡死形(hang_seconds, 请求挂起不返回)
    ERROR = "error"   # 异常抛出形
    DOWN = "down"     # 进程级不可用模拟形(立即拒, 非真实 kill)


class DownstreamUnavailableError(Exception):
    """演练注入故障的统一形态(非业务错误契约); 由网关捕获进降级路径。"""


class IdentityDownstream:
    """进程内模拟身份平台下游。

    失败锁定形=M01.F04 快照形(auth_impl.py L52-68 逐语义镜像); 用户库凭据与 token 值
    为合成(已申报)。延迟/异常/卡死为演练注入面, 与业务语义正交。"""

    def __init__(self) -> None:
        self.mode = DownstreamMode.OK
        self.extra_delay_ms = 0.0
        self.hang_seconds = T_DOWN_HANG_SECONDS
        self.hit_count = 0
        self.token_version = "v1"  # 段③ 用: 副本/缓存滞后差异的可观测面
        # 合成用户库: 字段形=SysUser.failed_attempts/locked_until 快照口径
        self.users = {
            "alice": {"password": "pw-alice", "failed_attempts": 0, "locked_until": None},
            "bob": {"password": "pw-bob", "failed_attempts": 0, "locked_until": None},
        }
        self.issued_tokens = 0
        self.now = 0.0  # 锁定窗计算用时钟(演练不触发解锁路径, 保持 0)

    def _lock_active(self, user: dict) -> bool:
        lu = user["locked_until"]
        return lu is not None and lu > self.now

    async def login(self, username: str, password: str):
        """返回 (status, body): 200 {access_token,token_version,username,expires_in} /
        401 {code:INVALID_CREDENTIALS,message} / 423 None(锁定空体, 快照口径)。"""
        self.hit_count += 1
        if self.extra_delay_ms > 0:
            await asyncio.sleep(self.extra_delay_ms / 1000.0)
        if self.mode == DownstreamMode.HUNG:
            await asyncio.sleep(self.hang_seconds)
            return (504, {"code": "GATEWAY_TIMEOUT", "message": "downstream hung"})
        if self.mode in (DownstreamMode.ERROR, DownstreamMode.DOWN):
            # DOWN 形拒绝前 5ms 让渡=故障检出时延模拟; 无让渡时事件循环整窗调度不到
            # 副本同步任务, 停刷计数恒 0(重跑#2 工艺伪象实锤, 修后读数才成立)
            if self.mode == DownstreamMode.DOWN:
                await asyncio.sleep(0.005)
            raise DownstreamUnavailableError("downstream unavailable (injected)")
        user = self.users.get(username)
        if user is None:
            return (401, {"code": "INVALID_CREDENTIALS", "message": "invalid credentials"})
        if self._lock_active(user):
            return (423, None)  # 锁定空体, auth_impl.py L5 家族口径
        if password != user["password"]:
            user["failed_attempts"] += 1
            if user["failed_attempts"] >= LOCKOUT_THRESHOLD:
                user["locked_until"] = self.now + LOCKOUT_MINUTES * 60.0
            return (401, {"code": "INVALID_CREDENTIALS", "message": "invalid credentials"})
        user["failed_attempts"] = 0
        user["locked_until"] = None
        self.issued_tokens += 1
        return (200, {
            "access_token": f"tok-{username}-{self.token_version}-{self.issued_tokens}",
            "token_version": self.token_version,
            "username": username,
            "expires_in": LOGIN_EXPIRES_IN,
        })

    async def health(self):
        """/health 探活形镜像(lab app.py L159-161): 匿名 200 纯探针无 body。"""
        return (200, b"")

# ---------------------------------------------------------------- 熔断器与网关
class BreakerBlocked(Exception):
    """熔断开断期拒绝(不触达下游)。"""


class CircuitBreaker:
    """滑动窗口错误率熔断器: closed→open→half-open→closed(+half-open 试探失败回开)。

    记账口径: 只对放行调用的真实失败记账(异常→False, 成功→True); 预算超时在熔断
    外层拦截, 不进窗口(静态 deviation 已申报)。"""

    def __init__(self, timeline: Timeline) -> None:
        self.state = "closed"
        self.window: deque = deque(maxlen=BR_WINDOW_SIZE)
        self.opened_at = 0.0
        self.half_open_done = 0
        self.timeline = timeline

    def _record(self, event: str, **extra) -> None:
        self.timeline.add(f"breaker:{event}", state_before_transition=self.state, **extra)

    def _error_rate(self) -> float:
        if not self.window:
            return 0.0
        return sum(1 for s in self.window if not s) / len(self.window)

    async def call(self, factory):
        """放行单次下游调用 factory(); 返回 (status, body); 拒绝/故障以异常表达。
        factory 仅在放行时创建协程, 避免被拦路径产生未 await 协程。"""
        if self.state == "open":
            if self.timeline.now() - self.opened_at < BR_OPEN_COOLDOWN_S:
                raise BreakerBlocked("open: cooldown 未满")
            self.state = "half_open"
            self.half_open_done = 0
            self._record("half_open_enter")
        if self.state == "half_open":
            if self.half_open_done >= BR_HALF_OPEN_PROBES:
                raise BreakerBlocked("half_open: 试探额度已满")
            try:
                status, body = await factory()
            except Exception:
                self.half_open_done += 1
                self.state = "open"
                self.opened_at = self.timeline.now()
                self.window.clear()
                self._record("half_open_fail_reopen")
                raise
            self.half_open_done += 1
            if self.half_open_done >= BR_HALF_OPEN_PROBES:
                self.state = "closed"
                self.window.clear()
                self._record("recovered_closed", probes=BR_HALF_OPEN_PROBES)
            return status, body
        # closed 态
        try:
            status, body = await factory()
        except Exception:
            self.window.append(False)
            if len(self.window) >= BR_MIN_REQUESTS and self._error_rate() >= BR_ERROR_RATE_THRESHOLD:
                self.state = "open"
                self.opened_at = self.timeline.now()
                self._record("opened", window=len(self.window),
                             err_rate=round(self._error_rate(), 3))
            raise
        self.window.append(True)
        return status, body


class AuthGateway:
    """进程内模拟 auth 网关上游: 下游调用(可选超时预算+可选熔断)→不可用时两级回退。

    回退级次: 会话缓存(本进程上次成功登录 payload)→只读副本(周期同步的用户记录);
    均未命中→503。/health 探活面直通。"""

    def __init__(self, downstream: IdentityDownstream,
                 breaker: CircuitBreaker | None = None) -> None:
        self.down = downstream
        self.breaker = breaker
        self.cache: dict[str, dict] = {}    # username -> {"payload", "cached_at"}
        self.replica: dict[str, dict] = {}  # username -> {"record", "last_synced"}
        self.inflight = 0
        self.peak_inflight = 0
        self.replica_sync_skipped = 0

    async def handle_health(self) -> dict:
        t0 = time.perf_counter()
        status, _body = await self.down.health()
        return {"route": HEALTH_ROUTE, "status": status,
                "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2)}

    async def handle_login(self, username: str, password: str,
                           budget_ms: float | None = None) -> dict:
        """单请求: 下游 login(带超时预算/熔断)→不可用时按 缓存→副本 两级回退。
        返回响应 dict(不抛业务异常)。"""
        t_start = time.perf_counter()
        self.inflight += 1
        self.peak_inflight = max(self.peak_inflight, self.inflight)
        try:
            if self.breaker is not None:
                op = self.breaker.call(lambda: self.down.login(username, password))
            else:
                op = self.down.login(username, password)
            try:
                if budget_ms is not None:
                    status, body = await asyncio.wait_for(op, budget_ms / 1000.0)
                else:
                    status, body = await op
            except asyncio.TimeoutError:
                return self._finish(t_start, {"status": 504, "served_by": "timeout",
                                              "budget_ms": budget_ms})
            except BreakerBlocked:
                return await self._fallback(username, t_start, reason="BreakerBlocked")
            except DownstreamUnavailableError:
                return await self._fallback(username, t_start,
                                            reason="DownstreamUnavailableError")
            if status == 200:
                self.cache[username] = {"payload": body, "cached_at": time.perf_counter()}
            return self._finish(t_start, {"status": status, "served_by": "downstream",
                                          "body": body})
        finally:
            self.inflight -= 1

    async def _fallback(self, username: str, t_start: float, reason: str) -> dict:
        hit = self.cache.get(username)
        if hit is not None:
            age_ms = (time.perf_counter() - hit["cached_at"]) * 1000.0
            return self._finish(t_start, {"status": 200, "served_by": "cache_fallback",
                                          "reason": reason, "body": hit["payload"],
                                          "freshness_ms": round(age_ms, 1)})
        rep = self.replica.get(username)
        if rep is not None:
            lag_ms = (time.perf_counter() - rep["last_synced"]) * 1000.0
            return self._finish(t_start, {"status": 200, "served_by": "replica_fallback",
                                          "reason": reason, "body": rep["record"],
                                          "freshness_ms": round(lag_ms, 1)})
        return self._finish(t_start, {"status": 503, "served_by": "none", "reason": reason})

    def _finish(self, t_start: float, resp: dict) -> dict:
        resp["latency_ms"] = round((time.perf_counter() - t_start) * 1000.0, 2)
        return resp

    async def run_replica_sync(self, stop: asyncio.Event) -> None:
        """只读副本同步循环: 主可用时刷新快照; 主不可用时停刷(滞后扩大机制)。"""
        while not stop.is_set():
            if self.down.mode in (DownstreamMode.ERROR, DownstreamMode.DOWN):
                self.replica_sync_skipped += 1
            else:
                for username, user in self.down.users.items():
                    self.replica[username] = {
                        "record": {"username": username,
                                   "token_version": self.down.token_version,
                                   "failed_attempts": user["failed_attempts"]},
                        "last_synced": time.perf_counter(),
                    }
            try:
                await asyncio.wait_for(stop.wait(), REPLICA_SYNC_INTERVAL_S)
            except asyncio.TimeoutError:
                pass

# ---------------------------------------------------------------- 分位数工具
def _pctl(values, q):
    s = sorted(values)
    if not s:
        return None
    idx = min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))
    return round(s[idx], 2)


# ---------------------------------------------------------------- 段① 超时治理阶梯
async def seg_timeout_ladder(down: IdentityDownstream) -> dict:
    """下游 HUNG 卡死形下, 无预算 vs 200/100/50ms 逐档并发实测:
    逐档报占用峰值/超时失败数/观察窗未决数/耗时分位。"""
    down.mode = DownstreamMode.HUNG
    down.extra_delay_ms = 0.0
    ladders = []
    for budget in TIMEOUT_BUDGETS_MS:
        gw = AuthGateway(down, breaker=None)  # 隔离熔断变量, 纯超时面
        latencies: list[float] = []
        timeouts = unresolved = unexpected = 0
        observe_note = ""
        tasks = [asyncio.create_task(gw.handle_login("alice", "pw-alice", budget_ms=budget))
                 for _ in range(T_CONCURRENCY)]
        if budget is None:
            await asyncio.sleep(T_OBSERVE_SECONDS)
            unresolved = sum(1 for t in tasks if not t.done())
            observe_note = (f"无预算档观察窗 {T_OBSERVE_SECONDS}s 内 {unresolved}/{T_CONCURRENCY}"
                            " 请求仍占用上游(未决, 需取消回收)")
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        else:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for r in results:
                if isinstance(r, BaseException):
                    unexpected += 1
                    DEVIATIONS_DYNAMIC.append(
                        f"段① budget={budget}ms 出现非预期异常: {type(r).__name__}: {r}")
                elif r["served_by"] == "timeout":
                    timeouts += 1
                    latencies.append(r["latency_ms"])
                else:
                    unexpected += 1
                    DEVIATIONS_DYNAMIC.append(
                        f"段① budget={budget}ms 卡死下游下出现非超时响应: served_by="
                        f"{r['served_by']} status={r['status']}")
        ladders.append({
            "budget_ms": budget,
            "requests": T_CONCURRENCY,
            "peak_inflight": gw.peak_inflight,
            "timeout_failed": timeouts,
            "unresolved_at_observe": unresolved,
            "unexpected": unexpected,
            "latency_ms_p50": _pctl(latencies, 0.5),
            "latency_ms_p95": _pctl(latencies, 0.95),
            "observe_note": observe_note,
        })
    down.mode = DownstreamMode.OK
    none_row = ladders[0]
    checks = {
        "无预算档占用打满并发": none_row["peak_inflight"] == T_CONCURRENCY,
        "无预算档观察窗存在未决请求": none_row["unresolved_at_observe"] >= 1,
        "各预算档全部超时失败且零异常": all(
            r["timeout_failed"] == T_CONCURRENCY and r["unexpected"] == 0
            for r in ladders[1:]),
        "各预算档耗时贴近预算(含余量)": all(
            r["latency_ms_p95"] is not None and r["latency_ms_p95"] <= r["budget_ms"] + T_BUDGET_SLACK_MS
            for r in ladders[1:]),
    }
    return {"step": "a_timeout_ladder", "pass": all(checks.values()),
            "ladders": ladders, "checks": checks}


# ---------------------------------------------------------------- 段② 熔断器三态迁移
async def seg_breaker(down: IdentityDownstream, tl: Timeline) -> dict:
    br = CircuitBreaker(tl)
    gw = AuthGateway(down, breaker=br)
    # phase1 健康基线: 先灌成功样本, 断言 closed
    phase1_all_ok = True
    for _ in range(B_HEALTHY_CALLS):
        r = await gw.handle_login("alice", "pw-alice")
        if r["status"] != 200:
            phase1_all_ok = False
    phase1_state = br.state
    # phase2 注错: closed→open→开断期被拦
    opened_at_call = None
    blocked = 0
    hit_freeze_violations = 0
    error_calls_consumed = 0
    down.mode = DownstreamMode.ERROR
    for i in range(1, B_ERROR_CALLS_MAX + 1):
        error_calls_consumed = i
        hits_before = down.hit_count
        try:
            await br.call(lambda: down.login("alice", "pw-alice"))
            status_kind = "success"
        except BreakerBlocked:
            blocked += 1
            if down.hit_count != hits_before:
                hit_freeze_violations += 1
            status_kind = "blocked"
        except DownstreamUnavailableError:
            status_kind = "downstream_error"
        if br.state == "open" and opened_at_call is None and status_kind == "downstream_error":
            opened_at_call = i
            tl.add("drill:breaker_opened", at_error_call=i)
    t_open_set = opened_at_call is not None
    hits_at_end = down.hit_count
    # phase3 半开试探失败 → 回开(下游仍在注错)
    await asyncio.sleep(BR_OPEN_COOLDOWN_S + 0.05)
    probe_fail_outcome = None
    try:
        await br.call(lambda: down.login("alice", "pw-alice"))
        probe_fail_outcome = "unexpected_success"
    except DownstreamUnavailableError:
        probe_fail_outcome = "fail_reopen"
    except BreakerBlocked:
        probe_fail_outcome = "blocked_unexpected"
    state_after_fail_probe = br.state
    # phase4 恢复: 下游痊愈 → half-open 试探 ×N → closed
    await asyncio.sleep(BR_OPEN_COOLDOWN_S + 0.05)
    down.mode = DownstreamMode.OK
    t_heal = tl.now()
    tl.add("drill:downstream_healed")
    recovery_calls = 0
    for _ in range(20):
        try:
            await br.call(lambda: down.login("alice", "pw-alice"))
        except Exception:
            pass
        recovery_calls += 1
        if br.state == "closed":
            break
    recovery_ms = round((tl.now() - t_heal) * 1000.0, 2)
    breaker_events = [e for e in tl.events if e["event"].startswith("breaker:")]
    states_seen = [e["event"].replace("breaker:", "") for e in breaker_events]
    checks = {
        "phase1 健康基线全过且 closed": phase1_all_ok and phase1_state == "closed",
        "phase2 熔断在注错窗内开启": t_open_set and opened_at_call <= B_ERROR_CALLS_MAX,
        "开断期存在被拦请求": blocked > 0,
        "被拦请求零下游命中(冻结)": hit_freeze_violations == 0,
        "half_open 试探失败回开": probe_fail_outcome == "fail_reopen"
                                  and state_after_fail_probe == "open",
        "痊愈后经 half-open 闭合": br.state == "closed"
                                    and "recovered_closed" in states_seen,
        "恢复调用数=半开试探额度": recovery_calls == BR_HALF_OPEN_PROBES,
        "下游注错消耗合法(<上限)": error_calls_consumed >= opened_at_call
                                    if opened_at_call else False,
    }
    if hits_at_end != down.hit_count and br.state != "closed":
        DEVIATIONS_DYNAMIC.append("段② 收尾时下游 hit_count 与预期不一致, 见 timeline")
    return {"step": "b_breaker", "pass": all(checks.values()), "checks": checks,
            "opened_at_error_call": opened_at_call,
            "blocked_during_open": blocked,
            "error_calls_consumed": error_calls_consumed,
            "downstream_hit_count_final": down.hit_count,
            "probe_fail_outcome": probe_fail_outcome,
            "recovery_calls": recovery_calls,
            "recovery_ms": recovery_ms,
            "breaker_events": breaker_events}

# ---------------------------------------------------------------- 段③ 降级路径(两类回退形态)
async def seg_fallback(down: IdentityDownstream) -> dict:
    """下游 DOWN(立即拒)形下: 缓存回退(alice, 登录过→缓存暖)与副本回退
    (bob, 仅副本暖)各 F_PER_FORM 请求, 报成功率/新鲜度/版本滞后/响应形差异。"""
    down.mode = DownstreamMode.OK
    down.token_version = "v1"
    gw = AuthGateway(down, breaker=None)
    stop = asyncio.Event()
    sync_task = asyncio.create_task(gw.run_replica_sync(stop))
    await asyncio.sleep(REPLICA_SYNC_INTERVAL_S * 3)  # 副本先同步两轮以上
    warm = await gw.handle_login("alice", "pw-alice")  # alice 缓存+副本双暖
    warm_ok = warm["status"] == 200 and warm["served_by"] == "downstream"
    down.token_version = "v2"  # 下游状态演进: 制造副本/缓存的版本滞后可观测面
    down.mode = DownstreamMode.DOWN
    cache_results: list[dict] = []
    replica_results: list[dict] = []
    for _ in range(F_PER_FORM):
        cache_results.append(await gw.handle_login("alice", "pw-alice"))
        replica_results.append(await gw.handle_login("bob", "pw-bob"))
    stop.set()
    await sync_task
    down.mode = DownstreamMode.OK
    cache_ok = sum(1 for r in cache_results
                   if r["served_by"] == "cache_fallback" and r["status"] == 200)
    replica_ok = sum(1 for r in replica_results
                     if r["served_by"] == "replica_fallback" and r["status"] == 200)
    cache_age_first = cache_results[0].get("freshness_ms")
    cache_age_last = cache_results[-1].get("freshness_ms")
    replica_lag_first = replica_results[0].get("freshness_ms")
    replica_ver = replica_results[0]["body"].get("token_version")
    cache_ver = cache_results[0]["body"].get("token_version")
    identity_ok = all(r["body"].get("username") == u
                      for r, u in [(cache_results[0], "alice"), (replica_results[0], "bob")])
    checks = {
        "warmup alice 登录成功": warm_ok,
        "缓存回退成功率 100%": cache_ok == F_PER_FORM,
        "副本回退成功率 100%": replica_ok == F_PER_FORM,
        "回退响应身份字段一致": identity_ok,
        "缓存形含完整登录 payload": "access_token" in cache_results[0]["body"],
        "副本形为记录形(无新签 token)": "access_token" not in replica_results[0]["body"],
        "版本滞后可观测(副本/缓存 v1 vs 下游 v2)": replica_ver == "v1" and cache_ver == "v1"
                                                       and down.token_version == "v2",
        "新鲜度读数在案": None not in (cache_age_first, cache_age_last, replica_lag_first),
        "副本停刷机制生效(主不可用期间)": gw.replica_sync_skipped > 0,
    }
    return {"step": "c_fallback", "pass": all(checks.values()), "checks": checks,
            "cache_success_rate": round(cache_ok / F_PER_FORM, 3),
            "replica_success_rate": round(replica_ok / F_PER_FORM, 3),
            "cache_freshness_ms_first": cache_age_first,
            "cache_freshness_ms_last": cache_age_last,
            "replica_lag_ms_first": replica_lag_first,
            "replica_sync_skipped": gw.replica_sync_skipped,
            "response_shape_diff": "缓存形=完整登录 payload(含 access_token/expires_in, "
                                   "版本 v1); 副本形=用户记录形(username/token_version/"
                                   "failed_attempts, 无新签 token); 两者身份字段一致但"
                                   "版本均滞后于下游当前 v2",
            "cache_ver": cache_ver, "replica_ver": replica_ver, "downstream_ver": down.token_version}


# ---------------------------------------------------------------- 段④ 故障注入演练(预案 m1-m4)
async def seg_fault_drill(down: IdentityDownstream, tl: Timeline) -> dict:
    """预案: m1 基线探活 → m2 延迟注入(延迟不熔断) → m3 异常注入(熔断+降级生效)
    → m4 恢复(半开→闭合); 全链时间线入 tl。"""
    down.mode = DownstreamMode.OK
    down.token_version = "v1"
    down.extra_delay_ms = 0.0
    br = CircuitBreaker(tl)
    gw = AuthGateway(down, breaker=br)
    # m1 基线: /health 探活 + 登录成功
    health_ok = 0
    for _ in range(D_BASELINE_PROBES):
        h = await gw.handle_health()
        if h["status"] == 200:
            health_ok += 1
    login_ok = 0
    for _ in range(2):
        r = await gw.handle_login("alice", "pw-alice")
        if r["status"] == 200:
            login_ok += 1
    tl.add("drill:m1_baseline_done", health_200=health_ok, login_200=login_ok)
    m1_hit = health_ok == D_BASELINE_PROBES and login_ok == 2 and br.state == "closed"
    # m2 延迟注入窗: 检出=延迟抬升, 但错误率 0 → 熔断不误开(预案「延迟不熔断」)
    tl.add("drill:m2_delay_injected", delay_ms=D_DELAY_MS)
    down.extra_delay_ms = D_DELAY_MS
    lat = []
    m2_all_ok = True
    for _ in range(D_DELAY_CALLS):
        r = await gw.handle_login("bob", "pw-bob")
        lat.append(r["latency_ms"])
        if r["status"] != 200:
            m2_all_ok = False
    down.extra_delay_ms = 0.0
    delay_p95 = _pctl(lat, 0.95)
    tl.add("drill:m2_delay_window_done", calls=D_DELAY_CALLS, latency_p95_ms=delay_p95)
    m2_hit = m2_all_ok and br.state == "closed" and delay_p95 >= D_DELAY_MS * 0.8
    # m3 异常注入窗: 检测(下游错误)→熔断开启→降级路径接管→开断期被拦
    tl.add("drill:m3_error_injected")
    down.mode = DownstreamMode.ERROR
    t_open = None
    blocked_m3 = 0
    fallback_served = 0
    m3_calls = 0
    for _ in range(D_ERROR_CALLS_MAX):
        m3_calls += 1
        r = await gw.handle_login("alice", "pw-alice")
        if r.get("reason") == "BreakerBlocked":
            blocked_m3 += 1
        if r["served_by"] in ("cache_fallback", "replica_fallback"):
            fallback_served += 1
        if br.state == "open" and t_open is None:
            t_open = tl.now()
            tl.add("drill:m3_breaker_open_detected")
        if t_open is not None and blocked_m3 >= 3 and fallback_served >= 1:
            break
    down.mode = DownstreamMode.OK
    tl.add("drill:m3_error_window_done", calls=m3_calls)
    m3_hit = t_open is not None and blocked_m3 > 0 and fallback_served > 0
    # m4 恢复: 下游痊愈 → cooldown → 半开试探 → closed
    t_heal = tl.now()
    tl.add("drill:m4_recover_begin")
    m4_hit = False
    while tl.now() - t_heal < D_RECOVER_DEADLINE_S:
        try:
            await br.call(lambda: down.login("alice", "pw-alice"))
        except Exception:
            pass
        if br.state == "closed":
            m4_hit = True
            break
        await asyncio.sleep(0.05)
    recovery_ms = round((tl.now() - t_heal) * 1000.0, 2)
    tl.add("drill:m4_recovered" if m4_hit else "drill:m4_recover_timeout",
           recovery_ms=recovery_ms, final_state=br.state)
    drill_events = [e for e in tl.events if e["event"].startswith("drill:")]
    milestones = {
        "m1_基线探活与登录": {"expected": "health 3×200 + login 2×200 + closed", "hit": m1_hit},
        "m2_延迟注入不熔断": {"expected": f"{D_DELAY_CALLS} 调用全 200 且 p95>="
                                         f"{D_DELAY_MS * 0.8:.0f}ms 且 closed", "hit": m2_hit,
                             "latency_p95_ms": delay_p95},
        "m3_异常注入熔断降级生效": {"expected": "熔断开启 + 被拦>0 + 回退成功>0", "hit": m3_hit,
                                    "calls_to_open_detect": m3_calls,
                                    "blocked": blocked_m3, "fallback_served": fallback_served},
        "m4_恢复闭合": {"expected": f"痊愈后 {D_RECOVER_DEADLINE_S}s 内半开试探闭合", "hit": m4_hit,
                        "recovery_ms": recovery_ms},
    }
    checks = {name: m["hit"] for name, m in milestones.items()}
    return {"step": "d_fault_drill", "pass": all(checks.values()), "checks": checks,
            "milestones": milestones, "drill_events": drill_events,
            "final_breaker_state": br.state}

# ---------------------------------------------------------------- 段⑤ 退耦复核与词面走读
SNAPSHOT_WALK_EXCLUDE = {".venv", ".git", "__pycache__"}


def walk_state(root: str) -> dict:
    """纯文件快照对拍底料: {相对路径: [size, mtime_ns]}(排除 .venv/.git/__pycache__)。"""
    state = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in SNAPSHOT_WALK_EXCLUDE]
        for fn in filenames:
            p = os.path.join(dirpath, fn)
            rel = os.path.relpath(p, root)
            try:
                st = os.stat(p)
                state[rel] = [st.st_size, st.st_mtime_ns]
            except OSError:
                state[rel] = ["stat-error", None]
    return state


def git_state(root: str) -> dict:
    """有 .git 快照的对拍底料: porcelain 零输出(干净)+ HEAD 不动。"""

    def run(args):
        proc = subprocess.run(["git", "-C", root] + args, capture_output=True,
                              text=True, encoding="utf-8", errors="replace")
        return proc.stdout.strip()

    return {"status_porcelain": run(["status", "--porcelain"]),
            "head": run(["rev-parse", "HEAD"])}


def walkthrough() -> dict:
    """冻结基线业务码词面走读: 三组治理词面 + bare timeout 参考计数。"""
    groups = {name: [] for name in WORD_GROUPS}
    timeout_ref: list[str] = []
    files_scanned = 0
    for root in (SAAS_SNAPSHOT, LAB_SNAPSHOT):
        src = os.path.join(root, "src")
        if not os.path.isdir(src):
            continue
        for dirpath, dirnames, filenames in os.walk(src):
            dirnames[:] = [d for d in dirnames if d not in SNAPSHOT_WALK_EXCLUDE]
            for fn in filenames:
                if not fn.endswith(".py"):
                    continue
                p = os.path.join(dirpath, fn)
                files_scanned += 1
                with open(p, encoding="utf-8", errors="replace") as f:
                    text = f.read()
                for i, line in enumerate(text.splitlines(), 1):
                    for name, rx in WORD_GROUPS.items():
                        if rx.search(line):
                            groups[name].append(f"{os.path.relpath(p, root)}:{i}: {line.strip()[:80]}")
                    if WORD_GROUP_TIMEOUT_REF.search(line):
                        timeout_ref.append(f"{os.path.relpath(p, root)}:{i}")
    return {"files_scanned": files_scanned,
            "groups": {k: {"hits": v, "count": len(v), "expected_zero": True}
                       for k, v in groups.items()},
            "governance_zero_hit": all(len(v) == 0 for v in groups.values()),
            "timeout_ref_count": len(timeout_ref),
            "timeout_ref_sample": timeout_ref[:10],
            "scope_note": WALKTHROUGH_SCOPE_NOTE}


# ---------------------------------------------------------------- 编排与回执
async def run_all() -> dict:
    tl = Timeline()
    down = IdentityDownstream()
    steps = {
        "a_timeout_ladder": await seg_timeout_ladder(down),
        "b_breaker": await seg_breaker(down, tl),
        "c_fallback": await seg_fallback(down),
        "d_fault_drill": await seg_fault_drill(down, tl),
    }
    return {"steps": steps, "timeline": tl.events}


def main(argv: list[str]) -> int:
    if "--self-check" in argv:
        return 0 if self_check() else 2
    t_start = time.perf_counter()
    before = {"lab_files": walk_state(LAB_SNAPSHOT), "saas_git": git_state(SAAS_SNAPSHOT)}
    result = asyncio.run(run_all())
    after = {"lab_files": walk_state(LAB_SNAPSHOT), "saas_git": git_state(SAAS_SNAPSHOT)}
    decouple = {
        "lab_zero_touch": before["lab_files"] == after["lab_files"],
        "lab_file_count": len(after["lab_files"]),
        "saas_git_clean_unchanged": before["saas_git"] == after["saas_git"],
        "saas_git_after": after["saas_git"],
    }
    wt = walkthrough()
    if not wt["governance_zero_hit"]:
        DEVIATIONS_DYNAMIC.append(
            "段⑤ 冻结基线词面走读出现非零命中(与零命中预期不符, 如实申报): "
            + "; ".join(f"{k}={v['count']}" for k, v in wt["groups"].items() if v["count"]))
    steps = result["steps"]
    steps["e_decoupling_walkthrough"] = {
        "step": "e_decoupling_walkthrough",
        "pass": decouple["lab_zero_touch"] and decouple["saas_git_clean_unchanged"],
        "decouple": decouple,
        "walkthrough": wt,
    }
    overall = all(v.get("pass") for v in steps.values())
    payload = {
        "chapter": "ch37",
        "bench": "ch37-drill-bench",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "env": {"python": sys.version.split()[0], "platform": platform.platform(),
                "python_executable": sys.executable, "timer": "time.perf_counter",
                "socket_bound": False, "port_note": "进程内模拟零端口绑定(端口纪律 6391 口径未触发)"},
        "duration_s": round(time.perf_counter() - t_start, 2),
        "rerun_log": RERUN_LOG,
        "deviations_static": DEVIATIONS_STATIC,
        "deviations_dynamic": DEVIATIONS_DYNAMIC,
        "steps": steps,
        "timeline": result["timeline"],
        "overall_pass": overall,
        "ok": overall,
    }
    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[ch37] 回执落盘: {OUTPUT_PATH}")
    for k, v in steps.items():
        print(f"[ch37] {k}: pass={v.get('pass')}")
    print(f"[ch37] overall_pass={overall}")
    return 0 if overall else 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
