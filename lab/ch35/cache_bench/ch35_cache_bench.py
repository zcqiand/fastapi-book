# -*- coding: utf-8 -*-
# 用途: ch35《多级缓存与失效策略》实测六段(两级缓存命中率与一致性窗口)——
#       (a) 命中率: 只预热 L2(L1 冷启=进程重启后 L2 还热的形态), 固定种子 zipf 倾斜
#           trace(3000 次)回放, 分记 L1 命中/L2 命中/全 miss 三档计数与比率
#       (b) 一致性窗口: 并发读者×写者, 以写库提交时刻为锚, 写库→缓存再一致时刻为脏读窗,
#           失效顺序 A(先失效L1再失效L2) vs B(先失效L2再失效L1) 各测一轮,
#           报窗宽分布 p50/p95/max 与脏读条数(按脏读来源层 L1/L2 分记)
#       (c) 击穿防线: 热点键过期瞬间 16 线程并发重建, 互斥单飞(singleflight)版
#           vs 裸重建版, 报回源次数对比与并发段墙钟
#       (d) 穿透防线: 不存在键空值缓存开/关两版, 480 次查询报穿透到存储的次数对比
#       (e) 雪崩防线: 300 键 TTL 固定 vs 加抖动(±10%), 设键后 pipeline 采样 PTTL
#           还原各键过期时刻落 100ms 桶, 报同刻过期峰值对比
#       (f) 退耦复核: Redis 进程落、键清理只删本实验前缀(ch35:*)、
#           checkout git status 复核仍干净
# 输入: 授权数据形态取自 checkout 源码 model 定义(只读, 零写入):
#       models/role_menu_grant.py  RoleMenuGrant{roleId, tenantId, menuIds(sorted), updatedAt}
#       models/sys_menu.py         SysMenu 12 字段(id/clientId/parentId/title/type/path/
#                                  component/perms/icon/sortOrder/status/createdAt)
#       models/sys_menu_type.py    SysMenuType = directory|menu|button
#       models/effective_menu_node.py  EffectiveMenuNode 树形(children 递归)
#       值为脚本内固定 uuid5+固定种子构造的等形实验数据, 非生产数据(deviation 申报);
#       存储层=进程内模拟源(dict+回源计数); Redis 127.0.0.1:6391 便携件(脚本起落子进程)
# Output: 同目录 ch35-cache-bench.json(六段读数+环境戳+deviations 全申报)
# 是否确定性: trace 分布/键集合/失效序列/单飞回源数/穿透回源数为固定种子下确定读数;
#             窗宽/脏读条数/墙钟/过期分桶边界为线程时序读数, 随轮次波动, 如实申报
#             不虚构(计时一律 time.perf_counter, 同 ch34 判例)
# 复用提示: 改顶部常量(TTL/线程数/trace 规模/键前缀)即可复跑; venv=_work/venv-ch02
#           (redis-py 8.2.1 已装, 缺则装: 先清 HTTP(S)_PROXY 四变量+阿里云镜像, 同 ch34);
#           键空间清理只删 ch35:* 前缀不 FLUSH 整实例; redis-py/服务端版本运行期读取;
#           实码 checkout 只读, 收尾复核 git status 干净; 零真实凭据, 端口 6391 实验期起落
import bisect
import json
import os
import platform
import random
import subprocess
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

import redis

RECEIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(RECEIPT_DIR))  # output/xr-know-026
CHECKOUT = os.path.join(PROJECT_ROOT, "_work", "checkouts", "saas-ch10")
REDIS_EXE = os.path.join(PROJECT_ROOT, "_work", "tools", "redis-5.0.14.1", "redis-server.exe")
REDIS_HOST, REDIS_PORT = "127.0.0.1", 6391
REDIS_URL_MASKED = f"redis://{REDIS_HOST}:{REDIS_PORT}/0"
KEY_PREFIX_GLOB = "ch35:*"

# ---- 实验参数(改这里即可复跑) ----
L1_TTL_S = 0.2      # 段a/b: L1 短 TTL(进程内近端, 工程口径 L1 短 L2 长)
L2_TTL_S = 60.0     # 段a: L2 长 TTL; 预热只填 L2
NULL_TTL_S = 5.0    # 段d: 空值缓存 TTL
TRACE_N = 3000      # 段a: 回放访问次数(卡面下限 2000)
ZIPF_S = 1.2        # 段a: 倾斜指数
PACE_S = 0.0004     # 段a: 每 op 步进, 使回放时长越过 L1 TTL(三档命中分布非平凡的前提)
CONS_WRITES = 20    # 段b: 每种失效顺序的写库次数
CONS_READERS = 4    # 段b: 并发读者线程数
CONS_GAP_S = 0.02   # 段b: 两步失效之间的注入缝(单进程下两步失效微秒级完成, 不注缝
                    #   窗口不可测; 缝只放大时序可见性, 不改变失效集合与顺序语义)
BRK_THREADS = 16    # 段c: 过期瞬间并发重建线程数
BRK_TTL_S = 0.15    # 段c: 热点键 TTL(L1=L2 同短)
BRK_LOADER_S = 0.03  # 段c: 回源成本模拟(放大单飞竞态窗)
PEN_KEYS = 40       # 段d: 不存在键数
PEN_REPEATS = 12    # 段d: 每键查询次数(40*12=480)
AVA_KEYS = 300      # 段e: 批量设键数
AVA_TTL_S = 2.0     # 段e: 基准 TTL
AVA_JITTER = 0.1    # 段e: 抖动幅度(±10%)
AVA_BUCKET_MS = 100  # 段e: 过期时刻分桶粒度

# 重跑台账(阶段二跑批时如实补记; 修脚本只许本件)
RERUN_LOG = [
    "重跑#1(段a过, 段b order B write5 炸「2s 未再一致」): 实验体自身写回竞态——miss 回源"
    "线程读到的旧值在写者完成失效后才回写 L2(读L2→删L2→回写L2 的窗口), 旧值以 60s TTL"
    "占位致探针超时; 修法=段b 回源装版本守卫 loader(写回前复读存储当前版本, 已前进则丢弃"
    "旧读, 不增回源计数); 该竞态真实系统同样存在(read-repair vs 失效), 生产以版本比对/"
    "分布式锁/TTL 兜底",
    "重跑#2(段b order B write6 同点再炸): 重跑#1 守卫只收窄未闭死——守卫在加载时校验, "
    "回写仍晚于失效(校验→回写之间仍有窗); 修法=键级锁改重入锁(RLock)使回源写回与失效"
    "互斥, 写回值在锁内经 fill_guard 复读对齐存储当前提交, 闭死旧值迟回写窗口; 失效缝"
    "在锁内不改变读者 L1/L2 命中路径的脏读计量",
    "重跑#3(段b 过, 段c 单飞回源数≠1): 重跑#2 重构自引入回归——单飞分支双检 miss 后"
    "出锁才回源, 锁内互斥失守(其余线程锁内双检仍 miss), 单飞退化裸重建; 修法=单飞模式"
    "回源收回双检同一临界区内(RLock 重入覆盖写回), 语义恢复「锁内双检→锁内回源」",
    "重跑#4(六段全过但段b读数归因不佳): 读者线程死循环不让 GIL, 写者一致性探针被饿死, "
    "窗宽被调度噪声抬到数百 ms(p50≈394ms vs 注入缝 20ms), 脏读条数被自旋速率灌水到"
    "百万级; 修法=读者加 0.3ms 步进(约 3300 读/秒/线程), 窗宽归因到失效缝而非调度噪声; "
    "前轮读数如实弃用, 本轮为申报读数",
]


# ---------------------------------------------------------------- Redis 子进程起落

class RedisProc:
    """便携 Redis 起落(同 ch34 工艺): 端口已在跑则复用不代杀; 本脚本起的进程由本脚本落。"""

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
            r.shutdown(nosave=True)  # 连接随关停断开, 驱动抛连接异常属预期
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
    """只清本实验前缀(ch35:*); SCAN 期间边扫边删会跳键, 复扫直到为空再返回删除总数。"""
    total = 0
    while True:
        keys = list(r.scan_iter(match=KEY_PREFIX_GLOB))
        if not keys:
            return total
        r.delete(*keys)
        total += len(keys)


def pct(xs, q):
    """分位数(最近秩法): 只用于时序读数汇总申报, 不作确定值。"""
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * (len(xs) - 1)))]


def zipf_trace(keys, n, s, seed):
    """固定种子 zipf 倾斜 trace: 权重 1/(rank^s), 同种子同序列(确定性抽样)。"""
    rnd = random.Random(seed)
    weights = [1.0 / (i + 1) ** s for i in range(len(keys))]
    total = sum(weights)
    cum, acc = [], 0.0
    for w in weights:
        acc += w
        cum.append(acc / total)
    return [keys[bisect.bisect_left(cum, rnd.random())] for _ in range(n)]


# ---------------------------------------------------------------- 数据面(等形实验数据)

def _uuid(tag):
    return str(uuid5(NAMESPACE_URL, f"ch35-bench/{tag}"))


def build_authorization_data():
    """等形实验数据: 字段形 1:1 对齐 checkout model(by_alias JSON 形), 值为固定 uuid5
    构造, 非生产数据(deviation 申报)。5 租户 x 10 角色 = 50 条 RoleMenuGrant 授权行形
    + 3 client 的 EffectiveMenuNode 菜单树形。menuIds 字典序 sorted(role_menus_impl
    GET 口径: sorted(menu_ids) 镜像)。"""
    grants = {}
    for t in range(5):
        tenant_id = _uuid(f"tenant-{t}")
        for ro in range(10):
            menu_ids = sorted(_uuid(f"menu-{t}-{ro}-{m}") for m in range(8))
            grants[f"ch35:grant:t{t}:r{ro}"] = {
                "roleId": _uuid(f"role-{t}-{ro}"),
                "tenantId": tenant_id,
                "menuIds": menu_ids,
                "updatedAt": "2026-12-17T00:00:00.000000+00:00",
            }
    trees = {}
    for c in range(3):
        cid = f"client-{c}"
        children = []
        for g in range(2):
            subs = [{
                "id": _uuid(f"menu-{c}-{g}-{m}"), "clientId": cid,
                "parentId": _uuid(f"dir-{c}-{g}"),
                "title": f"菜单{c}-{g}-{m}", "type": "menu",
                "path": f"/c{c}/g{g}/m{m}", "component": f"c{c}/g{g}/m{m}",
                "perms": f"c{c}:g{g}:m{m}", "icon": None,
                "sortOrder": m, "children": [],
            } for m in range(3)]
            children.append({
                "id": _uuid(f"dir-{c}-{g}"), "clientId": cid, "parentId": None,
                "title": f"目录{c}-{g}", "type": "directory",
                "path": f"/c{c}/g{g}", "component": None, "perms": None,
                "icon": None, "sortOrder": g, "children": subs,
            })
        trees[f"ch35:menu-tree:{cid}"] = {
            "id": _uuid(f"root-{c}"), "clientId": cid, "parentId": None,
            "title": f"根{c}", "type": "directory", "path": f"/c{c}",
            "component": None, "perms": None, "icon": None,
            "sortOrder": 0, "children": children,
        }
    return {"grants": grants, "menu_trees": trees}


class FakeStorage:
    """进程内模拟源: 授权数据唯一真身, 回源计数在此累加(命中缓存的读不经过这里);
    读者以直读 updatedAt 作脏读判据(判读不计数)。线程安全依赖 CPython GIL 的
    单项赋值原子性, 读侧不持锁。"""

    def __init__(self, data):
        self.grants = data["grants"]      # cache_key -> RoleMenuGrant 形 dict
        self.trees = data["menu_trees"]   # cache_key -> EffectiveMenuNode 形 dict
        self.fetches = 0                  # 回源计数

    def grant_loader(self, cache_key):
        self.fetches += 1
        return self.grants.get(cache_key)

    def tree_loader(self, cache_key):
        self.fetches += 1
        return self.trees.get(cache_key)

    def slow_grant_loader(self, cache_key):
        time.sleep(BRK_LOADER_S)          # 回源成本模拟(段c 放大单飞竞态窗)
        return self.grant_loader(cache_key)


# ---------------------------------------------------------------- 两级缓存实验体

class TwoLevelCache:
    """L1=进程内字典(条目带 expires_at, TTL 语义标注, 不引第三方缓存库),
    L2=Redis(SET PX); 读路径 L1→L2→回源回填; 写路径两种失效顺序:
    A=先失效 L1 再失效 L2 / B=先失效 L2 再失效 L1, 两步间可注缝(段b)。"""

    _NULL = "__ch35_null__"  # 段d 空值哨兵: L2 存此串 = 「查无此键」已被缓存

    def __init__(self, r, l1_ttl_s=L1_TTL_S, l2_ttl_s=L2_TTL_S, null_cache=False,
                 singleflight=False, gap_s=0.0, order="A", ttl_jitter=0.0, rnd=None,
                 fill_guard=None):
        self.r = r
        self.l1 = {}          # key -> {"value":..., "expires_at": perf_counter()+ttl}
        self.l1_ttl_s = l1_ttl_s
        self.l2_ttl_s = l2_ttl_s
        self.null_cache = null_cache
        self.singleflight = singleflight
        self.gap_s = gap_s
        self.order = order
        self.ttl_jitter = ttl_jitter
        self.rnd = rnd        # 段e 抖动随机源(固定种子)
        self.fill_guard = fill_guard  # 写回锁内复读存储当前提交(段b, 闭死迟回写窗)
        self.layers = {"L1": 0, "L2": 0, "miss": 0}
        self._locks = {}
        self._locks_mu = threading.Lock()

    def _l2_ttl_ms(self):
        ttl = self.l2_ttl_s
        if self.ttl_jitter and self.rnd is not None:
            ttl *= 1.0 + self.rnd.uniform(-self.ttl_jitter, self.ttl_jitter)
        return int(ttl * 1000)

    def _fill_l1(self, key, value, ttl_s):
        self.l1[key] = {"value": value, "expires_at": time.perf_counter() + ttl_s}

    def _key_lock(self, key):
        with self._locks_mu:
            # RLock: 单飞路径已在键锁内, 写回再入同锁(重跑#2 判例)
            return self._locks.setdefault(key, threading.RLock())

    def _l1_or_l2(self, key):
        """双检(单飞锁内): 返回 (value, layer) 或 None(两级皆空)。"""
        now = time.perf_counter()
        ent = self.l1.get(key)
        if ent is not None and ent["expires_at"] > now:
            return ent["value"], "L1"
        raw = self.r.get(key)
        if raw is None:
            return None
        if raw == self._NULL:
            self._fill_l1(key, None, NULL_TTL_S)
            return None, "L2"
        value = json.loads(raw)
        self._fill_l1(key, value, self.l1_ttl_s)
        return value, "L2"

    def get(self, key, loader):
        """读路径 L1→L2→回源回填; 返回 (value, layer), layer∈{L1,L2,miss}。"""
        now = time.perf_counter()
        ent = self.l1.get(key)
        if ent is not None:
            if ent["expires_at"] > now:
                self.layers["L1"] += 1
                return ent["value"], "L1"
            self.l1.pop(key, None)  # 过期即弃(懒清除)
        raw = self.r.get(key)
        if raw is not None:
            if raw == self._NULL:
                self._fill_l1(key, None, NULL_TTL_S)
                self.layers["L2"] += 1
                return None, "L2"
            value = json.loads(raw)
            self._fill_l1(key, value, self.l1_ttl_s)
            self.layers["L2"] += 1
            return value, "L2"
        if self.singleflight:
            with self._key_lock(key):
                hit = self._l1_or_l2(key)  # 双检: 拿到锁前可能已被并发者填好
                if hit is not None:
                    value, layer = hit
                    self.layers[layer] += 1
                    return value, layer
                # 锁内回源(单飞语义本体): 重跑#3 判例——回源必须在双检同一临界区内,
                # 出锁后回源则其余线程在锁内双检仍 miss, 单飞退化为裸重建
                value = self._fill_from_loader(key, loader(key))
                self.layers["miss"] += 1
                return value, "miss"
        value = loader(key)                # 全 miss → 回源(计数在 storage)
        value = self._fill_from_loader(key, value)
        self.layers["miss"] += 1
        return value, "miss"

    def _fill_from_loader(self, key, value):
        """回源写回(键级重入锁内): 与失效互斥; fill_guard 在锁内复读存储当前提交,
        写回值落后则对齐——闭死「旧值迟回写」窗口(重跑#2 判例)。"""
        with self._key_lock(key):
            if self.fill_guard is not None:
                live = self.fill_guard(key)
                if live is not None and (
                    value is None or value.get("updatedAt") != live.get("updatedAt")
                ):
                    value = live
            if value is None:
                if self.null_cache:
                    self.r.set(key, self._NULL, px=int(NULL_TTL_S * 1000))
                    self._fill_l1(key, None, NULL_TTL_S)
            else:
                self.r.set(key, json.dumps(value, ensure_ascii=False), px=self._l2_ttl_ms())
                self._fill_l1(key, value, self.l1_ttl_s)
        return value

    def invalidate(self, key, order=None):
        """写路径失效(键级锁内, 与写回互斥): 顺序 A=先 L1 后 L2 / B=先 L2 后 L1;
        两步间注 gap_s 缝(段b)。读者 L1/L2 命中路径不取锁, 脏读计量不受影响。"""
        order = order or self.order
        with self._key_lock(key):
            if order == "A":
                self.l1.pop(key, None)
                if self.gap_s:
                    time.sleep(self.gap_s)
                self.r.delete(key)
            else:
                self.r.delete(key)
                if self.gap_s:
                    time.sleep(self.gap_s)
                self.l1.pop(key, None)

    def put_l2(self, key, value):
        """段e 直填 L2(带抖动 TTL), 返回实际生效的 TTL 毫秒。"""
        ms = self._l2_ttl_ms()
        self.r.set(key, json.dumps(value, ensure_ascii=False), px=ms)
        return ms


# ---------------------------------------------------------------- 段a 命中率

def seg_a_hit_rate(r, storage):
    """只预热 L2(L1 冷启=进程重启后 L2 还热的形态), zipf trace 回放三档分记;
    留 8 键不预热, 保证全 miss 档非空(未预热键首次访问=回源+两级回填)。"""
    grant_keys = sorted(storage.grants)
    keys = grant_keys + sorted(storage.trees)
    preheated = set(keys[:len(keys) - 8])
    for key in keys:
        if key in preheated:
            value = storage.grants.get(key) or storage.trees.get(key)
            r.set(key, json.dumps(value, ensure_ascii=False), px=int(L2_TTL_S * 1000))
    trace = zipf_trace(keys, TRACE_N, ZIPF_S, seed=3526)
    cache = TwoLevelCache(r)
    t0 = time.perf_counter()
    for key in trace:
        loader = storage.grant_loader if key in storage.grants else storage.tree_loader
        cache.get(key, loader)
        time.sleep(PACE_S)
    wall = time.perf_counter() - t0
    layers = dict(cache.layers)
    total = sum(layers.values())
    assert total == TRACE_N, f"回放计数应恰为 {TRACE_N}"
    assert all(layers[k] > 0 for k in ("L1", "L2", "miss")), f"三档命中应均非空: {layers}"
    return {
        "trace_n": TRACE_N, "zipf_s": ZIPF_S, "keys_total": len(keys),
        "preheated": len(preheated), "cold_keys": len(keys) - len(preheated),
        "l1_ttl_s": L1_TTL_S, "l2_ttl_s": L2_TTL_S, "pace_s_per_op": PACE_S,
        "replay_wall_s": round(wall, 3),
        "layers": layers,
        "rates": {k: round(v / total, 4) for k, v in layers.items()},
        "storage_fetches_total": storage.fetches,
        "conclusion": (
            "zipf 倾斜下热点键经 L2 回填在 L1 短 TTL 窗内吸收绝大多数访问; L1 到期瞬间"
            "回落 L2 一跳再回填(热点被回填续命); 未预热键首次访问落全 miss 档并回源回填两级"
        ),
    }


# ---------------------------------------------------------------- 段b 一致性窗口

def _cons_grant(storage, order):
    ckey = f"ch35:cons:{order}"
    if ckey not in storage.grants:
        storage.grants[ckey] = {
            "roleId": _uuid(f"cons-role-{order}"),
            "tenantId": _uuid("cons-tenant"),
            "menuIds": sorted(_uuid(f"cons-menu-{order}-{m}") for m in range(8)),
            "updatedAt": "2026-12-17T00:00:00.000000+00:00",
        }
    return ckey


def seg_b_consistency(r, storage):
    """失效顺序 A/B 各测一轮。窗宽=写库提交→缓存再一致(探针读到新值)的时延;
    脏读=读者经缓存读到的 updatedAt != 存储直读 updatedAt, 按来源层分记。"""
    results = {}
    for order in ("A", "B"):
        ckey = _cons_grant(storage, order)
        # fill_guard: 写回锁内复读存储当前提交(闭死旧值迟回写窗口, 重跑#2 判例)
        cache = TwoLevelCache(r, gap_s=CONS_GAP_S, order=order,
                              fill_guard=lambda k: storage.grants.get(k))
        cache.get(ckey, storage.grant_loader)  # 预热(miss 回源回填, 形态同段a)
        stop = threading.Event()
        dirty = Counter()
        dmu = threading.Lock()

        def reader():
            while not stop.is_set():
                value, layer = cache.get(ckey, storage.grant_loader)
                live = storage.grants[ckey]["updatedAt"]
                if value is None or value["updatedAt"] != live:
                    with dmu:
                        dirty["dirty"] += 1
                        dirty[f"via_{layer}"] += 1
                time.sleep(0.0003)  # 读者步进: 防 GIL 饿死写者探针抬高窗宽噪声(重跑#4)

        readers = [threading.Thread(target=reader, daemon=True) for _ in range(CONS_READERS)]
        for th in readers:
            th.start()
        windows_ms = []
        phase_t0 = time.perf_counter()
        fetch_at_start = storage.fetches
        for w in range(CONS_WRITES):
            new = dict(storage.grants[ckey])
            new["updatedAt"] = datetime.now(timezone.utc).isoformat()
            t0 = time.perf_counter()
            storage.grants[ckey] = new      # 写库提交 = 窗口锚点
            cache.invalidate(ckey)          # 两步失效, 缝内为脏读窗
            deadline = time.perf_counter() + 2.0
            while time.perf_counter() < deadline:
                value, _layer = cache.get(ckey, storage.grant_loader)
                if value is not None and value["updatedAt"] == new["updatedAt"]:
                    break
            else:
                stop.set()
                for th in readers:
                    th.join(timeout=1)
                raise AssertionError(f"order {order} write {w}: 2s 内未再一致")
            windows_ms.append(round((time.perf_counter() - t0) * 1000, 3))
        stop.set()
        for th in readers:
            th.join(timeout=2)
        assert dirty["dirty"] > 0, f"order {order}: 缝内应产生脏读(读者常驻)"
        results[order] = {
            "invalidation_order": ("先失效L1再失效L2" if order == "A" else "先失效L2再失效L1"),
            "writes": CONS_WRITES, "readers": CONS_READERS,
            "gap_ms": round(CONS_GAP_S * 1000, 1), "reader_pace_s": 0.0003,
            "window_ms": {"p50": pct(windows_ms, 0.50), "p95": pct(windows_ms, 0.95),
                          "max": max(windows_ms), "all": windows_ms},
            "dirty_reads_total": dirty["dirty"],
            "dirty_via_L1": dirty["via_L1"], "dirty_via_L2": dirty["via_L2"],
            "storage_fetches_in_phase": storage.fetches - fetch_at_start,
            "phase_wall_s": round(time.perf_counter() - phase_t0, 3),
        }
    return {
        "anchor": "写库提交时刻(写库→缓存再一致)",
        "dirty_read_judge": "读者经缓存读到的 updatedAt != 存储直读 updatedAt",
        "A": results["A"], "B": results["B"],
        "conclusion": (
            "两种失效顺序在注缝窗内均产生脏读: A 顺序缝内读者落 L2 旧值, B 顺序缝内读者"
            "落 L1 旧值——失效集合相同, 脏读暴露层不同; 窗宽分布与脏读条数如实分记"
        ),
    }


# ---------------------------------------------------------------- 段c 击穿防线

def seg_c_breakdown(r, storage):
    """热点键 L1=L2 同短 TTL, 到期瞬间 16 线程过 Barrier 并发读:
    裸重建=全员回源 vs 互斥单飞=锁内双检仅首者回源。回源数以 storage.fetches 快照差计。"""
    ckey = "ch35:hot:grant"
    storage.grants[ckey] = {
        "roleId": _uuid("hot-role"), "tenantId": _uuid("hot-tenant"),
        "menuIds": sorted(_uuid(f"hot-menu-{m}") for m in range(8)),
        "updatedAt": "2026-12-17T00:00:00.000000+00:00",
    }

    def burst(variant):
        cache = TwoLevelCache(r, l1_ttl_s=BRK_TTL_S, l2_ttl_s=BRK_TTL_S,
                              singleflight=(variant == "singleflight"))
        cache.get(ckey, storage.slow_grant_loader)          # 预热
        time.sleep(BRK_TTL_S + 0.15)                        # 等 L1+L2 双双过期
        before = storage.fetches
        barrier = threading.Barrier(BRK_THREADS)
        vals, layers = [], Counter()
        vals_mu = threading.Lock()
        t0 = time.perf_counter()

        def one():
            barrier.wait()
            v, layer = cache.get(ckey, storage.slow_grant_loader)
            with vals_mu:
                vals.append(json.dumps(v, sort_keys=True))
                layers[layer] += 1

        threads = [threading.Thread(target=one) for _ in range(BRK_THREADS)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        return {
            "variant": variant, "threads": BRK_THREADS, "ttl_s": BRK_TTL_S,
            "origin_fetches": storage.fetches - before,
            "layers": dict(layers),
            "distinct_values": len(set(vals)),
            "burst_wall_s": round(time.perf_counter() - t0, 3),
        }

    naive = burst("naive")
    sf = burst("singleflight")
    assert naive["origin_fetches"] == BRK_THREADS, "裸重建: 并发全员回源"
    assert sf["origin_fetches"] == 1, "互斥单飞: 仅首者回源, 其余锁内双检命中"
    assert sf["distinct_values"] == 1, "单飞重建后所有读者读到同一新值"
    return {
        "loader_latency_s": BRK_LOADER_S,
        "naive": naive, "singleflight": sf,
        "conclusion": (
            "过期瞬间 16 线程并发: 裸重建全员穿透到存储(回源=线程数), 互斥单飞仅 1 次回源"
            "其余在锁上等重建完成后双检命中——击穿防护把回源放大从 O(并发度) 压到 O(1)"
        ),
    }


# ---------------------------------------------------------------- 段d 穿透防线

def seg_d_penetration(r, storage):
    """40 个不存在键 x 12 次 = 480 次查询: 空值缓存关=次次穿透回源 vs
    开=每键仅首次穿透(空值哨兵入 L2+L1, 短 TTL)。"""
    def probe(null_cache):
        cache = TwoLevelCache(r, null_cache=null_cache)
        before = storage.fetches
        layers = Counter()
        for k in range(PEN_KEYS):
            key = f"ch35:ghost:{k:03d}"
            for _ in range(PEN_REPEATS):
                _v, layer = cache.get(key, storage.grant_loader)
                layers[layer] += 1
        return {
            "null_cache": null_cache, "queries": PEN_KEYS * PEN_REPEATS,
            "origin_fetches": storage.fetches - before,
            "layers": dict(layers), "null_ttl_s": NULL_TTL_S,
        }

    off = probe(False)
    on = probe(True)
    assert off["origin_fetches"] == PEN_KEYS * PEN_REPEATS, "空值缓存关: 每次查询都穿透"
    assert on["origin_fetches"] == PEN_KEYS, "空值缓存开: 每键仅首次穿透"
    return {
        "ghost_keys": PEN_KEYS, "off": off, "on": on,
        "conclusion": (
            "不存在的角色键次次查询在关态全量穿透到存储; 开态下首次查询把空值哨兵缓存"
            "短 TTL, 后续查询在 L1/L2 命中「查无此键」, 穿透从 O(查询数) 压到 O(键数)"
        ),
    }


# ---------------------------------------------------------------- 段e 雪崩防线

def seg_e_avalanche(r):
    """300 键同基准 TTL: 固定 vs ±10% 抖动。设键后 pipeline 采样 PTTL 还原各键过期
    时刻落 100ms 桶取峰值——固定版同刻过期, 抖动版错峰。"""
    def burst(jitter, seed):
        cache = TwoLevelCache(r, ttl_jitter=jitter, rnd=random.Random(seed))
        keys = [f"ch35:ava:{jitter}:{k:03d}" for k in range(AVA_KEYS)]
        for key in keys:
            cache.put_l2(key, {"k": key, "v": "ava"})
        pipe = r.pipeline(transaction=False)
        for key in keys:
            pipe.pttl(key)
        now_ms = time.time() * 1000
        buckets = Counter()
        for pttl in pipe.execute():
            buckets[int((now_ms + pttl) // AVA_BUCKET_MS)] += 1
        peak = max(buckets.values())
        return {
            "jitter": jitter, "keys": AVA_KEYS, "ttl_base_s": AVA_TTL_S,
            "bucket_ms": AVA_BUCKET_MS, "buckets_used": len(buckets),
            "peak_same_slot": peak, "peak_share": round(peak / AVA_KEYS, 4),
        }

    fixed = burst(0.0, seed=3527)
    jit = burst(AVA_JITTER, seed=3527)
    assert fixed["peak_same_slot"] >= AVA_KEYS * 0.6, "固定 TTL: 同刻过期峰值应占绝对多数"
    assert jit["peak_same_slot"] < fixed["peak_same_slot"], "加抖动: 峰值应显著低于固定版"
    return {
        "method": "设键后 pipeline 采样 PTTL 还原过期时刻(服务端相对时基), 落 100ms 桶",
        "fixed": fixed, "jittered": jit,
        "conclusion": (
            "固定 TTL 的 300 键过期时刻聚在少数 100ms 桶内(同刻过期峰值≈满额); "
            "±10% 抖动把过期时刻摊开到多个桶, 同刻过期峰值大幅下降——雪崩防护的本质"
            "是把失效点从同步改异步"
        ),
    }


# ---------------------------------------------------------------- 段f 退耦复核 + 收尾

def git_readonly_review():
    def run(*args):
        done = subprocess.run(["git", "-C", CHECKOUT, *args], capture_output=True,
                              text=True, encoding="utf-8", errors="replace")
        return done.stdout.strip()
    return {"head_sha": run("rev-parse", "HEAD"),
            "status_porcelain": run("status", "--porcelain")}


def main():
    proc = RedisProc()
    r, redis_how = proc.start()
    storage = FakeStorage(build_authorization_data())
    try:
        purged_initial = purge_keyspace(r)
        info = r.info("server")
        hit = seg_a_hit_rate(r, storage)
        cons = seg_b_consistency(r, storage)
        brk = seg_c_breakdown(r, storage)
        pen = seg_d_penetration(r, storage)
        ava = seg_e_avalanche(r)
        purged_final = purge_keyspace(r)
        redis_stop = proc.stop(r)
        try:
            redis.Redis(host=REDIS_HOST, port=REDIS_PORT, protocol=2).ping()
            down = False
        except redis.exceptions.ConnectionError:
            down = True
        gitrev = git_readonly_review()
        assert down, "段f: 本脚本起的 Redis 应已落"
        assert gitrev["status_porcelain"] == "", f"段f: checkout 应保持干净: {gitrev['status_porcelain']}"
        decouple = {
            "keyspace_deleted_initial": purged_initial,
            "keyspace_deleted_final": purged_final,
            "key_prefix": KEY_PREFIX_GLOB, "flush_instance": False,
            "redis_stop": redis_stop, "redis_down_after_stop": down,
            "checkout_head_sha": gitrev["head_sha"],
            "checkout_status_porcelain": gitrev["status_porcelain"],
            "checkout_readonly": True,
            "pass": bool(down and gitrev["status_porcelain"] == ""),
        }

        installed = {"redis": redis.__version__, "python": platform.python_version()}
        deviations = []
        deviations.extend(RERUN_LOG)
        if redis_how == "reused-pre-existing":
            deviations.append("Redis 端口已在跑(同款便携件), 复用未代杀; 复跑前置同参")
        deviations += [
            "授权数据形取自 checkout model 定义(RoleMenuGrant/SysMenu/SysMenuType/"
            "EffectiveMenuNode), 值为固定 uuid5 构造的等形实验数据, 非生产数据",
            "存储层为进程内模拟源(dict+回源计数), 非真实 DB; 段c 回源成本以 loader 内 "
            "30ms sleep 模拟",
            "段b 两步失效间注入 20ms 缝: 单进程下两步失效微秒级完成, 不注缝窗口不可测; "
            "缝只放大时序可见性, 不改变失效集合与顺序语义",
            "段b 单进程模拟局限: 多进程部署中 L1 失效经广播存在未达窗, 本实验每臂仅一个 "
            "L1 实例, 未模拟跨进程 L1 副本",
            "段a L1 TTL=0.2s 短值+每 op 0.4ms 步进: 使回放时长越过 L1 TTL, 三档命中"
            "分布因此非平凡; 热点键被 L2 回填持续续命属形态读数非缺陷",
            "窗宽/脏读条数/墙钟/过期分桶边界为线程时序读数, 随轮次波动, 不锁死",
            "redis-py 连接显式 protocol=2(便携 5.x 服务端无 RESP3, 同 ch34 判例)",
            "checkout 全程只读, 零真实凭据; 端口 6391 实验期起落, 键清理只删 ch35:* 前缀",
        ]
        receipt = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "chapter": 35,
            "title": "多级缓存与失效策略",
            "env_stamp": {
                "installed": installed,
                "redis_server": {
                    "version": info.get("redis_version", ""),
                    "endpoint": REDIS_URL_MASKED,
                    "how": redis_how,
                    "form": "便携 Windows 件(tporadowski/redis 构建), 实验期由脚本起落"
                            "子进程, 非系统服务; 非钉版依赖, 只作实验后端",
                    "exe": REDIS_EXE,
                },
                "checkout": {
                    "path": CHECKOUT, "readonly": True,
                    "models_read": ["models/role_menu_grant.py", "models/sys_menu.py",
                                    "models/sys_menu_type.py", "models/effective_menu_node.py"],
                    "impl_read": ["impl/role_menus_impl.py"],
                    "head_sha": decouple["checkout_head_sha"],
                },
            },
            "hit_rate": hit,
            "consistency_window": cons,
            "breakdown": brk,
            "penetration": pen,
            "avalanche": ava,
            "decouple_review": decouple,
            "deviations": deviations,
        }
        out_path = os.path.join(RECEIPT_DIR, "ch35-cache-bench.json")
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(receipt, f, ensure_ascii=False, indent=1)
        print("receipt:", out_path)
        print(f"[a] 命中率: {hit['layers']} rates={hit['rates']} wall={hit['replay_wall_s']}s")
        for order in ("A", "B"):
            c = cons[order]
            print(f"[b-{order}] {c['invalidation_order']} 窗ms p50={c['window_ms']['p50']} "
                  f"p95={c['window_ms']['p95']} max={c['window_ms']['max']} "
                  f"脏读={c['dirty_reads_total']}(L1={c['dirty_via_L1']}/L2={c['dirty_via_L2']})")
        print(f"[c] 回源 naive={brk['naive']['origin_fetches']} "
              f"sf={brk['singleflight']['origin_fetches']} | "
              f"[d] 穿透 off={pen['off']['origin_fetches']} on={pen['on']['origin_fetches']}")
        print(f"[e] 峰值 fixed={ava['fixed']['peak_same_slot']}/{AVA_KEYS} "
              f"jitter={ava['jittered']['peak_same_slot']}/{AVA_KEYS} "
              f"(buckets {ava['fixed']['buckets_used']} vs {ava['jittered']['buckets_used']})")
        print(f"[f] redis_stop={decouple['redis_stop']} down={down} "
              f"checkout_status=''{gitrev['status_porcelain']}'' pass={decouple['pass']}")
    finally:
        proc.stop(r)


if __name__ == "__main__":
    main()
