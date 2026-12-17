# -*- coding: utf-8 -*-
# ch25-contract-bench.py
# 用途：契约 lint + 变更红线检测二合一演示脚本（xr-know-026 第 25 章实验副本，作者实验留档）
# 输入：脚本内构造的演示规格（参照规格 / lint 违例样本 / 5 发候选规格），不读仓内任何文件
# 输出：stdout 逐发读数；加 --json 时额外输出机器可读 JSON（供回执归档）
# 确定性：同输入同输出，可重复运行；规格与判定全部内置，无随机、无网络、无外部文件、无时间戳
# 复用提示：`--case m1..m5` 单发复跑检测段；`--lint-sample base|viol` 单独复跑 lint 读数；无参数=全量走一遍
# 依赖：仅 python 标准库（argparse/copy/json/re/sys），零第三方依赖，禁 pip 安装

import argparse
import copy
import json
import re
import sys

HTTP_METHODS = ("get", "post", "put", "patch", "delete")


# ---------- 参照规格（脚本内构造的演示规格，OpenAPI 3.1 最小形态；不是仓内文件） ----------
# 设计取舍：列表端点用查询参数表达分页且默认值写死 0/20，与 lint L2 对齐；
# UserItem 只留 4 个字段（2 必填 2 可选），足以让 5 发样本各自只触碰一条红线。
def build_reference_spec():
    user_item = {
        "type": "object",
        "required": ["userId", "displayName"],
        "properties": {
            "userId": {"type": "string", "description": "用户唯一标识"},
            "displayName": {"type": "string", "description": "显示名"},
            "status": {"type": "string", "description": "账号状态：active 或 disabled"},
            "createdAt": {"type": "string", "description": "创建时间（ISO 8601 文本）"},
        },
    }
    return {
        "openapi": "3.1.0",
        "info": {"title": "家族用户服务（演示规格）", "version": "1.0.0"},
        "paths": {
            "/api/v1/users": {
                "get": {
                    "operationId": "listUsers",
                    "summary": "用户列表（分页）",
                    "parameters": [
                        {
                            "name": "page",
                            "in": "query",
                            "required": False,
                            "description": "页码，从 0 起",
                            "schema": {"type": "integer", "default": 0},
                        },
                        {
                            "name": "pageSize",
                            "in": "query",
                            "required": False,
                            "description": "每页条数",
                            "schema": {"type": "integer", "default": 20},
                        },
                    ],
                    "responses": {
                        "200": {
                            "description": "成功返回用户列表",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": {"$ref": "#/components/schemas/UserItem"},
                                    }
                                }
                            },
                        },
                        "400": {"description": "分页参数不合法"},
                    },
                }
            },
            "/api/v1/users/{userId}": {
                "get": {
                    "operationId": "getUser",
                    "summary": "用户详情",
                    "parameters": [
                        {
                            "name": "userId",
                            "in": "path",
                            "required": True,
                            "description": "用户唯一标识",
                            "schema": {"type": "string"},
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "成功返回用户详情",
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/UserItem"}
                                }
                            },
                        },
                        "404": {"description": "用户不存在"},
                    },
                }
            },
        },
        "components": {"schemas": {"UserItem": user_item}},
    }


def build_violation_spec():
    # lint 违例样本：在参照规格上故意制造 2 处违例（详情端点删 operationId、删 404 错误响应），
    # 预期 L1 与 L3 各命中一条，L2/L4 不命中（验证 lint 不误伤）。
    spec = copy.deepcopy(build_reference_spec())
    detail = spec["paths"]["/api/v1/users/{userId}"]["get"]
    del detail["operationId"]
    del detail["responses"]["404"]
    return spec


# ---------- lint 段：对单份规范自身的合规检查（4 条规则） ----------
# 列表操作的判定口径：GET 方法且路径不含路径参数（即集合端点）。
def lint_spec(spec):
    hits = []
    for path, item in spec.get("paths", {}).items():
        for method, op in item.items():
            if method not in HTTP_METHODS:
                continue
            label = f"{method.upper()} {path}"
            # L1 每个操作必须有 operationId（生成代码的函数名由此而来，缺失会退化为机械命名）
            if not op.get("operationId"):
                hits.append(f"L1 {label}: 操作缺 operationId")
            # L2 列表操作必须带 page/pageSize 参数且默认值为 0 与 20
            op_params = op.get("parameters", [])
            has_path_param = any(p.get("in") == "path" for p in op_params)
            if method == "get" and not has_path_param and "{" not in path:
                query = {
                    p.get("name"): p for p in op_params if p.get("in") == "query"
                }
                page = query.get("page")
                if page is None or page.get("schema", {}).get("default") != 0:
                    hits.append(f"L2 {label}: 缺 page 参数或默认值不是 0")
                size = query.get("pageSize")
                if size is None or size.get("schema", {}).get("default") != 20:
                    hits.append(f"L2 {label}: 缺 pageSize 参数或默认值不是 20")
            # L3 每个操作必须声明至少一个 4XX 错误响应（调用方需要可预期的失败形态）
            responses = op.get("responses", {})
            if not any(str(code).startswith("4") for code in responses):
                hits.append(f"L3 {label}: 未声明任何 4XX 错误响应")
    # L4 字段必须带 description（覆盖 components.schemas 下全部属性）
    for name, schema in spec.get("components", {}).get("schemas", {}).items():
        for field, fschema in schema.get("properties", {}).items():
            if not fschema.get("description"):
                hits.append(f"L4 {name}.{field}: 字段缺 description")
    return hits


# ---------- 检测段：参照规格与候选规格逐项比对（4 条红线） ----------
# 路径归一：把 {xxx} 统一替换为 {} 后再对位，路径参数改名才不会被误判成端点删除。
def normalize_path(path):
    return re.sub(r"\{[^}]+\}", "{}", path)


def path_param_names(path):
    return re.findall(r"\{([^}]+)\}", path)


def detect_changes(reference, candidate):
    hits = []
    ref_paths = reference.get("paths", {})
    cand_paths = candidate.get("paths", {})
    # 按 (归一路径, 方法) 对位——两边的路径表各自归一后再比对
    ref_ops = {}
    cand_ops = {}
    for path, item in ref_paths.items():
        for method in item:
            if method in HTTP_METHODS:
                ref_ops[(normalize_path(path), method)] = (path, item[method])
    for path, item in cand_paths.items():
        for method in item:
            if method in HTTP_METHODS:
                cand_ops[(normalize_path(path), method)] = (path, item[method])
    # R1 删除端点：参照规格里存在的操作在候选规格里找不到对位
    for key in sorted(ref_ops):
        if key not in cand_ops:
            hits.append(f"R1 删除端点：{key[1].upper()} {ref_ops[key][0]}")
    # R4 路径参数变更（改名或删除）：归一路径对位后比较花括号里的参数名序列
    for key in sorted(ref_ops):
        if key not in cand_ops:
            continue
        ref_names = path_param_names(ref_ops[key][0])
        cand_names = path_param_names(cand_ops[key][0])
        if ref_names != cand_names:
            hits.append(
                f"R4 路径参数变更：{key[1].upper()} {ref_ops[key][0]} -> {cand_ops[key][0]}"
                f"（参照参数序 {ref_names}，候选参数序 {cand_names}）"
            )
    # R2/R3 逐 schema 比对字段：以双方同名的 schema 为对位范围
    ref_schemas = reference.get("components", {}).get("schemas", {})
    cand_schemas = candidate.get("components", {}).get("schemas", {})
    for name in sorted(ref_schemas):
        ref_schema = ref_schemas[name]
        if name not in cand_schemas:
            hits.append(f"R2 schema 缺失：{name} 在候选规格中不存在")
            continue
        cand_schema = cand_schemas[name]
        ref_props = ref_schema.get("properties", {})
        cand_props = cand_schema.get("properties", {})
        # R2 字段删除或类型变更
        for field in sorted(ref_props):
            if field not in cand_props:
                hits.append(f"R2 字段删除：{name}.{field} 在候选规格中被移除")
            elif ref_props[field].get("type") != cand_props[field].get("type"):
                hits.append(
                    f"R2 类型变更：{name}.{field} "
                    f"{ref_props[field].get('type')} -> {cand_props[field].get('type')}"
                )
        # R3 必填收紧：参照规格里的可选字段在候选规格里变成必填
        ref_required = set(ref_schema.get("required", []))
        cand_required = set(cand_schema.get("required", []))
        for field in sorted(ref_props):
            if field in cand_required and field not in ref_required:
                hits.append(f"R3 必填收紧：{name}.{field} 由可选转为必填")
    return hits


# ---------- 5 发样本：每发在参照规格副本上做一处变更，逐发独立比对 ----------
def mutate_m1():
    # m1 删除端点：整条详情端点从候选规格中移除（预期 R1）
    spec = copy.deepcopy(build_reference_spec())
    del spec["paths"]["/api/v1/users/{userId}"]
    return spec


def mutate_m2():
    # m2 字段类型漂移：userId 由 string 变 integer（预期 R2）
    spec = copy.deepcopy(build_reference_spec())
    spec["components"]["schemas"]["UserItem"]["properties"]["userId"]["type"] = "integer"
    return spec


def mutate_m3():
    # m3 必填收紧：status 由可选转必填（预期 R3）
    spec = copy.deepcopy(build_reference_spec())
    schema = spec["components"]["schemas"]["UserItem"]
    schema["required"] = sorted(schema["required"] + ["status"])
    return spec


def mutate_m4():
    # m4 路径参数改名：userId -> id（预期 R4；归一路径对位保证不误报 R1）
    spec = copy.deepcopy(build_reference_spec())
    spec["paths"]["/api/v1/users/{id}"] = spec["paths"].pop("/api/v1/users/{userId}")
    return spec


def mutate_m5():
    # m5 兼容对照：新增可选字段 email（预期零命中、退出码 0，验证不误报）
    spec = copy.deepcopy(build_reference_spec())
    spec["components"]["schemas"]["UserItem"]["properties"]["email"] = {
        "type": "string",
        "description": "可选联系邮箱",
    }
    return spec


CASES = [
    ("m1", "删除端点", mutate_m1),
    ("m2", "字段类型漂移 userId string->integer", mutate_m2),
    ("m3", "必填收紧 status 可选转必填", mutate_m3),
    ("m4", "路径参数改名 userId->id", mutate_m4),
    ("m5", "兼容对照 新增可选字段 email", mutate_m5),
]


def run_case(case_id, title, mutator):
    candidate = mutator()
    hits = detect_changes(build_reference_spec(), candidate)
    exit_code = 1 if hits else 0
    return {
        "case": case_id,
        "title": title,
        "hits": hits,
        "exit_code": exit_code,
    }


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(
        description="契约 lint + 变更红线检测二合一演示脚本（本章实验副本）"
    )
    parser.add_argument("--case", choices=[c[0] for c in CASES], help="单发复跑某一发检测样本")
    parser.add_argument(
        "--lint-sample", choices=["base", "viol"], dest="lint_sample", help="单独复跑 lint 读数"
    )
    parser.add_argument("--json", action="store_true", help="额外输出机器可读 JSON")
    args = parser.parse_args()

    # 单发模式：退出码跟随该发判定（命中=1 / 通过=0），供逐发实测取读数
    if args.lint_sample:
        spec = build_reference_spec() if args.lint_sample == "base" else build_violation_spec()
        hits = lint_spec(spec)
        exit_code = 1 if hits else 0
        print(f"[lint {args.lint_sample}] 命中 {len(hits)} 条 -> 退出码 {exit_code}")
        for h in hits:
            print(f"  - {h}")
        if args.json:
            print(json.dumps({"lint_sample": args.lint_sample, "hits": hits,
                              "exit_code": exit_code}, ensure_ascii=False, indent=2))
        return exit_code

    if args.case:
        case = next(c for c in CASES if c[0] == args.case)
        result = run_case(*case)
        print(f"[{result['case']}] {result['title']}")
        print(f"  命中 {len(result['hits'])} 条 -> 退出码 {result['exit_code']}")
        for h in result["hits"]:
            print(f"  - {h}")
        if args.json:
            print(json.dumps(result, ensure_ascii=False, indent=2))
        return result["exit_code"]

    # 全量模式：lint 2 发读数 + 检测 5 发逐发比对；脚本本体退出码固定 0（读数看逐发行）
    results = []
    base_hits = lint_spec(build_reference_spec())
    viol_hits = lint_spec(build_violation_spec())
    lint_results = [
        {"case": "lint-base", "title": "参照规格 lint", "hits": base_hits,
         "exit_code": 1 if base_hits else 0},
        {"case": "lint-viol", "title": "违例样本 lint", "hits": viol_hits,
         "exit_code": 1 if viol_hits else 0},
    ]
    for entry in CASES:
        results.append(run_case(*entry))
    for r in lint_results + results:
        print(f"[{r['case']}] {r['title']}")
        print(f"  命中 {len(r['hits'])} 条 -> 退出码 {r['exit_code']}")
        for h in r["hits"]:
            print(f"  - {h}")
    if args.json:
        print(json.dumps({"lint": lint_results, "cases": results},
                         ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
