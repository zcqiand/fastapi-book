# -*- coding: utf-8 -*-
"""配置漂移检查脚本（ch23 写作期实验件，可复跑）。

用途：对一组 env 文件做三类确定性机检——
  ①缺键：基准键集中有、目标环境文件缺；
  ②越权键：目标环境文件多出、基准未登记；
  ③同键值形态漂移：同一键在基准与目标中的值形态不同
    （布尔/整数/URL/CSV-URL/数据库串等），形态由分类器推断，不比对字面值。

输入：
  --baseline <env文件>   键集与形态基准（值只用于形态分类，零输出落盘）
  --env NAME=<env文件>   待检环境，可多次出现
输出：
  stdout 逐发检出明细（JSON 行：kind/env/key/detail，detail 只含键名与形态标签，
  永不输出任何取值——secret 键只判存在性）；退出码 0=干净 / 1=有漂移 / 2=用法错误。
是否确定性：是（同输入同输出，无随机、无网络）。
复用提示：路径全部参数化，可复用于其他仓的 env 三件套；新增形态类型改
  classify() 一处即可。
"""

from __future__ import annotations

import argparse
import json
import re
import sys

DB_URL_RE = re.compile(r"^postgresql(\+\w+)?://")
URL_RE = re.compile(r"^https?://")
UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
PLACEHOLDER_RE = re.compile(r"^<.*>$")

# 为什么值形态标签而非值本身：检出明细会进回执与正文素材，
# 形态标签（int/bool/…）足以定位漂移类别，字面值可能夹带敏感信息。
SECRET_KEYS = {"JWT_SIGNING_KEY", "PG_PASSWORD", "SECRET_KEY"}


def parse_env(path: str) -> dict[str, str]:
    """解析 KEY=VALUE 行；注释与空行跳过；值保留在内存，仅供分类。"""
    pairs: dict[str, str] = {}
    with open(path, encoding="utf-8") as fh:
        for lineno, raw in enumerate(fh, 1):
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                raise SystemExit(f"usage-error: {path}:{lineno} 不是 KEY=VALUE 行")
            key, _, value = line.partition("=")
            pairs[key.strip()] = value.strip()
    return pairs


def classify(value: str) -> str:
    """推断值形态标签；secret 类键一律归 placeholder，不做值面比较。"""
    if value in ("", "<from-secret-store>") or PLACEHOLDER_RE.match(value):
        return "placeholder"
    low = value.lower()
    if low in ("true", "false"):
        return "bool"
    if value.isdigit():
        return "int"
    if UUID_RE.match(value):
        return "uuid"
    if DB_URL_RE.match(value):
        return "db-url"
    if "," in value and all(URL_RE.match(p.strip()) for p in value.split(",") if p.strip()):
        return "csv-url"
    if URL_RE.match(value):
        return "url"
    return "str"


def check(baseline: dict[str, str], env_name: str, target: dict[str, str]) -> list[dict]:
    findings: list[dict] = []
    # ①缺键：基准有目标无。secret 键同样适用——缺签发密钥比取值错误更致命。
    for key in baseline.keys() - target.keys():
        findings.append(
            {
                "kind": "missing_key",
                "env": env_name,
                "key": key,
                "detail": "基准登记键在目标环境缺失",
            }
        )
    # ②越权键：目标有基准无。未登记键意味着某环境私改配置面，
    # 家族镜像环境间会静默分叉，必须显式登记或删除。
    for key in target.keys() - baseline.keys():
        findings.append(
            {
                "kind": "unauthorized_key",
                "env": env_name,
                "key": key,
                "detail": "目标环境存在基准未登记键",
            }
        )
    # ③同键值形态漂移：只比形态标签；secret 键只验存在（前面缺键已覆盖），
    # 不做任何值面比较，取值全程零输出。
    for key in baseline.keys() & target.keys():
        if key in SECRET_KEYS:
            findings.append(
                {
                    "kind": "secret_presence",
                    "env": env_name,
                    "key": key,
                    "detail": "存在性验证通过（取值零读取零输出）",
                }
            )
            continue
        base_shape, target_shape = classify(baseline[key]), classify(target[key])
        if base_shape != target_shape:
            findings.append(
                {
                    "kind": "shape_drift",
                    "env": env_name,
                    "key": key,
                    "detail": f"形态漂移 {base_shape} -> {target_shape}",
                }
            )
    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="env 配置漂移机检（三类检查面）")
    parser.add_argument("--baseline", required=True, help="键集与形态基准 env 文件")
    parser.add_argument(
        "--env", action="append", required=True, metavar="NAME=PATH", help="待检环境 NAME=路径"
    )
    args = parser.parse_args(argv)

    try:
        baseline = parse_env(args.baseline)
    except OSError as exc:
        print(f"usage-error: 基准文件不可读: {exc}", file=sys.stderr)
        return 2

    exit_code = 0
    for spec in args.env:
        name, sep, path = spec.partition("=")
        if not sep or not name or not path:
            print(f"usage-error: --env 须为 NAME=PATH 形式, 收到 {spec!r}", file=sys.stderr)
            return 2
        try:
            target = parse_env(path)
        except OSError as exc:
            print(f"usage-error: 环境文件不可读: {exc}", file=sys.stderr)
            return 2
        findings = check(baseline, name, target)
        for item in findings:
            print(json.dumps(item, ensure_ascii=False))
            # 检出漂移或 secret 只验存在都改变退出语义：
            # secret_presence 属验证通过，不计漂移；其余三类任一命中即非零。
            if item["kind"] != "secret_presence":
                exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
