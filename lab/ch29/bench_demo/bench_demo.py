# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
# 用法三步：uvicorn 起服务 → 运行本脚本并发请求 → 读取每轮分位延迟与吞吐。
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.request import urlopen

URL = "http://127.0.0.1:8000/health"  # 实验环境起服务后的探活路径
THREADS = 8                           # 并发线程数
REQUESTS_PER_ROUND = 400              # 每轮请求总数
ROUNDS = 3                            # 轮数：多轮取样削单轮抖动

def one_request():
    start = time.perf_counter()
    try:
        with urlopen(URL, timeout=5) as resp:
            resp.read()
    except OSError:
        return None
    return time.perf_counter() - start  # 单请求耗时（秒）

for round_no in range(1, ROUNDS + 1):
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        results = list(pool.map(lambda _: one_request(), range(REQUESTS_PER_ROUND)))
    wall = time.perf_counter() - start
    costs = sorted(r * 1000 for r in results if r is not None)
    errors = REQUESTS_PER_ROUND - len(costs)
    def pct(p):  # 分位延迟：p 比的请求耗时不高于该值
        return costs[min(len(costs) - 1, int(len(costs) * p))]
    print(f"第 {round_no} 轮：P50={pct(0.50):.2f}ms P95={pct(0.95):.2f}ms "
          f"P99={pct(0.99):.2f}ms 吞吐={REQUESTS_PER_ROUND / wall:.1f}req/s 错误={errors}")
