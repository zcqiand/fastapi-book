# -*- coding: utf-8 -*-
"""ch23 settings 两层配置演跑 runner（写作期实验件，可复跑）。

用途：驱动 checkout 内 deploy/settings_pydantic_example.py 跑三个场景——
  A 文件层加载：.env 提供非敏感键 + 进程环境变量注入敏感键（值仅内存构造）；
  B 覆盖层验证：同名键进程环境变量 > .env 文件（pydantic-settings 固定次序）；
  C fail-fast：必需键缺失时 ValidationError 被捕获并转非零退出。
输入：checkout 实验件路径 + ch23_samples/demo.env。
输出：stdout 逐场景 JSON 行（只含键名/层归属/计数，敏感键取值零输出）；
  退出码 0=三场景全部符合预期 / 1=任一场景不符。
是否确定性：是。
复用提示：换配置模型时改 import 目标与场景键名即可，层序断言逻辑可整段复用。
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys

REPO = r"D:\qiand-life\1-projects\xr-knowledge-suite\output\xr-know-026\_work\checkouts\saas-ch10"
SETTINGS_PY = os.path.join(REPO, "deploy", "settings_pydantic_example.py")
DEMO_ENV = os.path.join(
    r"D:\qiand-life\1-projects\xr-knowledge-suite\output\xr-know-026\_work\receipts",
    "ch23_samples",
    "demo.env",
)

# 敏感键取值只在内存构造的 synthetic 串（满足 ≥32 字符约束），任何文件零落盘。
SYNTHETIC_SIGNING_KEY = "demo-only-synthetic-" + "x" * 24


def load_settings_class():
    spec = importlib.util.spec_from_file_location("settings_pydantic_example", SETTINGS_PY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.AppSettings


def main() -> int:
    AppSettings = load_settings_class()
    results: list[dict] = []
    ok = True

    # —— 场景 A：文件层加载（敏感键走进程环境变量层，值不进任何文件） ——
    os.environ["JWT_SIGNING_KEY"] = SYNTHETIC_SIGNING_KEY
    for stale in ("JWT_TTL_SECONDS",):
        os.environ.pop(stale, None)
    try:
        s = AppSettings(_env_file=DEMO_ENV)
        results.append(
            {
                "scene": "A_file_layer_load",
                "pass": True,
                # 摘要只报非敏感键形态信息与来源层，敏感键只报「已注入进程层」
                "issuer_from": "env_file",
                "ttl_seconds": s.jwt_ttl_seconds,
                "origins_count": len(s.cors_origins),
                "signing_key_source": "process_env(in-memory)",
                "signing_key_value_emitted": False,
            }
        )
    except Exception as exc:  # noqa: BLE001 — 场景失败也要留档原因后继续
        ok = False
        results.append({"scene": "A_file_layer_load", "pass": False, "error": type(exc).__name__})

    # —— 场景 B：覆盖层验证（进程环境变量须压过 .env 文件取值） ——
    os.environ["JWT_SIGNING_KEY"] = SYNTHETIC_SIGNING_KEY
    os.environ["JWT_TTL_SECONDS"] = "3600"  # demo.env 里是 1800，环境变量应胜出
    try:
        s = AppSettings(_env_file=DEMO_ENV)
        passed = s.jwt_ttl_seconds == 3600
        ok = ok and passed
        results.append(
            {
                "scene": "B_env_overrides_file",
                "pass": passed,
                "file_layer_value": 1800,
                "loaded_ttl_seconds": s.jwt_ttl_seconds,
                "winner": "process_env" if passed else "unexpected",
            }
        )
    except Exception as exc:  # noqa: BLE001
        ok = False
        results.append({"scene": "B_env_overrides_file", "pass": False, "error": type(exc).__name__})

    # —— 场景 C：fail-fast（必需键缺失 → ValidationError → 非零退出语义） ——
    # 报缺键时 loc 是 validation_alias（UPPER_SNAKE 环境键名）而非字段名——
    # 用户面对的是环境键面，错误信息跟着键面走才可直接对照 env-file 排查。
    os.environ.pop("JWT_SIGNING_KEY", None)
    os.environ.pop("JWT_TTL_SECONDS", None)
    try:
        AppSettings(_env_file=DEMO_ENV)
        ok = False
        results.append(
            {"scene": "C_missing_key_fails_fast", "pass": False, "error": "no ValidationError raised"}
        )
    except Exception as exc:  # noqa: BLE001
        missing = sorted(
            str(e["loc"][0]) for e in getattr(exc, "errors", list)() if e["type"] == "missing"
        )
        passed = missing == ["JWT_SIGNING_KEY"]
        ok = ok and passed
        results.append(
            {
                "scene": "C_missing_key_fails_fast",
                "pass": passed,
                "missing_keys": missing,
                "error_type": type(exc).__name__,
            }
        )

    for row in results:
        print(json.dumps(row, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
