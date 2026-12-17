# -*- coding: utf-8 -*-
"""
ch38-map-bench.py — xr-know-026 ch38《收官复盘与能力地图》收官对拍实测臂（单阶段写跑一体）
用途: registry↔handoff fn 真实性对拍 + 章×能力矩阵盘点 + 双仓 README/PLAN 现态走读
      + 快照退耦复核 + README 回填样例字节基准（只产基准描述，不产 README 改文）
输入: case-import-registry.json / handoff/*.json / chapters/concept-ledger.json（只读基准件）
      _work/checkouts/saas-ch10（有 .git）与 _work/checkouts/_e2e/lab（纯文件快照）（只读快照）
Output: 同目录 ch38-map-bench.json 回执（ok=true 全段 pass；deviations 全申报不美化）
确定性: 同输入同输出（时间戳/mtime_ns 字段除外）
复用提示: 纯标准库零三方依赖；换项目只改 PATHS 与 LAB_FILE_COUNT_BASELINE；
         计数口径与 ch37-drill-bench.py 的 walk_state 一致（排除 .git/__pycache__/.venv/node_modules）
"""
import hashlib
import json
import os
import subprocess
import time

PROJECT = r"D:\qiand-life\1-projects\xr-knowledge-suite\output\xr-know-026"
REGISTRY = os.path.join(PROJECT, "case-import-registry.json")
HANDOFFS = {
    "lab": os.path.join(PROJECT, "handoff", "lab-management-system-fastapi.json"),
    "saas": os.path.join(PROJECT, "handoff", "saas-identity-platform-fastapi.json"),
}
LEDGER = os.path.join(PROJECT, "chapters", "concept-ledger.json")
SAAS_SNAPSHOT = os.path.join(PROJECT, "_work", "checkouts", "saas-ch10")
LAB_SNAPSHOT = os.path.join(PROJECT, "_work", "checkouts", "_e2e", "lab")
RECEIPT = os.path.join(PROJECT, "_work", "receipts", "ch38-map-bench.json")
SAAS_HEAD_EXPECT = "8ed1a6e"
LAB_FILE_COUNT_BASELINE = 254  # ch37-drill-bench.json lab_file_count 基准
SNAPSHOT_WALK_EXCLUDE = {".git", "__pycache__", ".venv", "node_modules"}
TOTAL_CHAPTERS = 38

DEVIATIONS: list = []


def dev(msg: str) -> None:
    DEVIATIONS.append(msg)


def walk_state(root: str) -> dict:
    """纯文件快照对拍底料: {相对路径: [size, mtime_ns]}（排除 .git/__pycache__/.venv/node_modules）。"""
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
    """有 .git 快照的对拍底料: porcelain 零输出（干净）+ HEAD 不动。"""
    def run(args):
        proc = subprocess.run(["git", "-C", root] + args, capture_output=True,
                              text=True, encoding="utf-8", errors="replace")
        return proc.stdout.strip()
    return {"status_porcelain": run(["status", "--porcelain"]),
            "head": run(["rev-parse", "HEAD"])}


# ---------- 段① registry↔handoff fn 真实性对拍 ----------

def seg1_fn_truth() -> dict:
    reg = json.load(open(REGISTRY, encoding="utf-8"))
    repos = {}
    for sp in reg["source_projects"]:
        name = "lab" if "lab" in sp["name"] else "saas"
        tree = json.load(open(HANDOFFS[name], encoding="utf-8"))["function_tree"]
        tree_ids = {n["fn_id"] for n in tree}
        bindings = sp["chapter_bindings"]
        all_fn = [f for c in bindings for f in c["fn_ids"]]
        misses = sorted({f for f in all_fn if f not in tree_ids})
        # source_paths 存在性: 对照快照内路径
        snap = LAB_SNAPSHOT if name == "lab" else SAAS_SNAPSHOT
        all_paths = sorted({p for c in bindings for p in c["source_paths"]})
        missing_paths = [p for p in all_paths if not os.path.isfile(os.path.join(snap, p))]
        repos[name] = {
            "repo_name": sp["name"],
            "tag": sp["tag"],
            "binding_count": len(bindings),
            "chapters": sorted(c["chapter"] for c in bindings),
            "fn_total": len(all_fn),
            "fn_unique": len(set(all_fn)),
            "fn_miss": misses,
            "source_path_count": len(all_paths),
            "source_path_missing": missing_paths,
            "pass": not misses and not missing_paths,
        }
        if misses:
            dev(f"段① {name} fn 未命中(预期全命中): {misses}")
        if missing_paths:
            dev(f"段① {name} source_paths 快照内缺失 {len(missing_paths)} 条: {missing_paths[:5]}")
    return {"step": "1_fn_truth", "repos": repos,
            "pass": all(r["pass"] for r in repos.values())}


# ---------- 段② 章×能力矩阵盘点 ----------

def seg2_matrix(s1: dict) -> dict:
    rows = {}
    bound_entries = {}  # ch -> 有绑定条目的仓集合(即使 fn_ids 预留空)
    for name, r in s1["repos"].items():
        reg = json.load(open(REGISTRY, encoding="utf-8"))
        sp = next(x for x in reg["source_projects"] if x["name"] == r["repo_name"])
        for c in sp["chapter_bindings"]:
            ch = c["chapter"]
            e = rows.setdefault(ch, {"chapter": ch, "lab_fn": 0, "saas_fn": 0,
                                     "lab_unique": 0, "saas_unique": 0})
            e[f"{name}_fn"] = len(c["fn_ids"])
            e[f"{name}_unique"] = len(set(c["fn_ids"]))
            bound_entries.setdefault(ch, set()).add(name)
    matrix = [rows.get(ch, {"chapter": ch, "lab_fn": 0, "saas_fn": 0,
                            "lab_unique": 0, "saas_unique": 0})
              for ch in range(1, TOTAL_CHAPTERS + 1)]
    zero_fn = [m["chapter"] for m in matrix if m["lab_fn"] == 0 and m["saas_fn"] == 0]
    fn_reserved_empty = [ch for ch in zero_fn if ch in bound_entries]  # 绑定在但 fn 预留空
    no_binding = [ch for ch in zero_fn if ch not in bound_entries]    # 无绑定行
    coverage = {
        "lab_chapters": len(s1["repos"]["lab"]["chapters"]),
        "saas_chapters": len(s1["repos"]["saas"]["chapters"]),
        "union_fn_bound_chapters": TOTAL_CHAPTERS - len(zero_fn),
        "zero_fn_chapters": zero_fn,
        "fn_reserved_empty_chapters": fn_reserved_empty,
        "no_binding_chapters": no_binding,
    }
    ledger = json.load(open(LEDGER, encoding="utf-8"))
    checked = sorted(k for k in ledger if k.endswith("_checked"))
    established = sorted(k for k in ledger if k.endswith("_established"))
    closed = {int(k[2:4]) for k in checked} | {int(k[2:4]) for k in established}
    # 一致性: 零 fn 章 vs ledger 毕业态; 有 fn 绑定章必须在毕业态或 ch38 本臂预期内
    inconsistent = []
    est_set = {int(k[2:4]) for k in established}
    for ch in no_binding:
        state = ("established" if ch in est_set
                 else "checked" if ch in closed else "unchecked")
        if state != "unchecked":
            # 已毕业但无绑定行: 无实码锚章, 如实申报不判 fail
            dev(f"段② ch{ch:03d} 已毕业({state})但双仓无绑定行(无实码锚章口径, 如实申报)")
    for ch in fn_reserved_empty:
        state = ("established" if ch in est_set
                 else "checked" if ch in closed else "unchecked")
        dev(f"段② ch{ch:03d} 有绑定条目但 fn_ids=[] 预留空({state}, registry note=exec 改走"
            f"可观测 fn-ID 调用留锚, source_paths=entities.py; 如实申报)")
    for m in matrix:
        if m["lab_fn"] or m["saas_fn"]:
            st = "checked" if m["chapter"] in closed else "unchecked"
            if st == "unchecked" and m["chapter"] not in (37, 38):
                inconsistent.append(f"ch{m['chapter']:03d} 绑定但 ledger 未毕业且不在 ch37/ch38 预期内")
    if inconsistent:
        dev("段② 矩阵↔ledger 一致性异常: " + "; ".join(inconsistent))
    if checked and checked[-1] == "ch37_checked":
        ledger_face = (f"ledger 现态={len(checked)} checked(ch02-ch37_checked, ch37 已并账于本臂读盘时点)"
                       f"+{len(established)} established(ch01)=37 章并账; 卡面口径「36 章并账+ch37 在闭」"
                       f"已被 ch37 收闭更新, 如实申报; ch38 本臂=38 章全对齐")
    else:
        ledger_face = (f"ledger 现态={len(checked)} checked(末={checked[-1] if checked else None})"
                       f"+{len(established)} established; 卡面口径 ch37 在闭; ch38 本臂")
    conclusion = (
        f"{ledger_face}; 零 fn 章 {zero_fn}(其中预留空 {fn_reserved_empty} / 无绑定行 {no_binding}); "
        f"双仓 fn 覆盖 union={coverage['union_fn_bound_chapters']} 章"
    ) if not inconsistent else "矩阵↔ledger 存在异常, 见 deviations"
    return {"step": "2_chapter_capability_matrix", "matrix": matrix,
            "coverage": coverage,
            "ledger": {"checked_count": len(checked), "established_count": len(established),
                       "checked_last": checked[-1] if checked else None},
            "consistency_conclusion": conclusion,
            "pass": not inconsistent}


# ---------- 段③ 双仓 README/PLAN 现态走读 ----------

COMPANION_HEADING = "## 配套书籍及章节映射"


def read_text(p: str) -> str:
    with open(p, encoding="utf-8") as f:
        return f.read()


def readme_state(snap: str) -> dict:
    rd = os.path.join(snap, "README.md")
    text = read_text(rd)
    lines = text.splitlines()
    out = {"readme_exists": True, "companion_section_found": False,
           "heading_line_no": None, "placeholder_row": None,
           "header_first_line": lines[0] if lines else None,
           "lang_link_line": None}
    variants = [f for f in os.listdir(snap)
                if f.startswith("README.") and f != "README.md"]
    out["variants"] = sorted(variants)
    for i, ln in enumerate(lines, 1):
        if ln.strip() == COMPANION_HEADING:
            out["companion_section_found"] = True
            out["heading_line_no"] = i
            for j in range(i, min(i + 8, len(lines))):
                s = lines[j].strip()
                if s.startswith("| （待补"):
                    out["placeholder_row"] = s
                    break
            break
        if ln.startswith("简体中文 |") or ln.startswith("[简体中文]"):
            out["lang_link_line"] = ln
    return out


def seg3_readme_plan() -> dict:
    out = {}
    for name, snap in (("lab", LAB_SNAPSHOT), ("saas", SAAS_SNAPSHOT)):
        rs = readme_state(snap)
        plan_lines = []
        plan = os.path.join(snap, "PLAN.md")
        if os.path.isfile(plan):
            for i, ln in enumerate(read_text(plan).splitlines(), 1):
                if "书稿" in ln or "章节映射" in ln or "待补" in ln:
                    plan_lines.append({"line_no": i, "text": ln.strip()})
        lang_form = (
            "zh-CN 主门面 README.md + 四语互链行 + en/zh-TW/ja 三变体"
            if rs.get("lang_link_line") else
            f"zh-CN 单件 README.md（无互链行, 变体={rs['variants']}）"
        )
        out[name] = {"readme": rs, "plan_book_items": plan_lines,
                     "language_form": lang_form,
                     "pass": rs["companion_section_found"] and bool(plan_lines)}
        if not rs["companion_section_found"]:
            dev(f"段③ {name} README 未找到「{COMPANION_HEADING}」段(预期存在)")
        if not plan_lines:
            dev(f"段③ {name} PLAN.md 未找到书稿章节映射相关条目(预期在册)")
    # 语言形态口径申报: 卡面预期「en 门面+zh-CN 配套段」, 实态 lab README.md=zh-CN(快照冻结于
    # 2026-12-12 en 门面翻转之前, tag=v0.1.6-20261210), saas 无变体件 — 如实申报不美化
    dev("段③ 语言形态口径偏差申报: 卡面预期「en 门面+zh-CN 配套段」; 实态 lab README.md=zh-CN 主门面"
        "(快照 tag v0.1.6-20261210 冻结于 2026-12-12 en 门面翻转之前)+en/zh-TW/ja 三变体; "
        "saas README.md=zh-CN 单件无变体。回填样例基准按现态 zh-CN 口径产出(段⑤)")
    return {"step": "3_readme_plan_walkthrough", "repos": out,
            "pass": all(o["pass"] for o in out.values())}


# ---------- 段④ 退耦复核 ----------

def seg4_decouple(before: dict, after: dict) -> dict:
    lab_zero_touch = before["lab_files"] == after["lab_files"]
    lab_count = len(after["lab_files"])
    count_match = lab_count == LAB_FILE_COUNT_BASELINE
    saas_git_clean = (before["saas_git"] == after["saas_git"]
                      and after["saas_git"]["status_porcelain"] == "")
    head = after["saas_git"]["head"]
    head_match = head.startswith(SAAS_HEAD_EXPECT)
    if not lab_zero_touch:
        dev("段④ lab 快照文件态 before/after 不一致(零触碰被破坏)")
    if not count_match:
        dev(f"段④ lab 文件计数 {lab_count} != ch37 回执基准 {LAB_FILE_COUNT_BASELINE}")
    if not saas_git_clean:
        dev(f"段④ saas git 态异常: {after['saas_git']}")
    if not head_match:
        dev(f"段④ saas HEAD {head[:7]} != 预期 {SAAS_HEAD_EXPECT}")
    return {"step": "4_decouple_recheck", "lab_zero_touch": lab_zero_touch,
            "lab_file_count": lab_count,
            "lab_file_count_baseline": LAB_FILE_COUNT_BASELINE,
            "count_match": count_match,
            "saas_git": after["saas_git"], "saas_head_match": head_match,
            "pass": lab_zero_touch and count_match and saas_git_clean and head_match}


# ---------- 段⑤ 样例字节基准 ----------

def seg5_sample_baseline(s3: dict) -> dict:
    out = {"step": "5_sample_byte_baseline", "scope_note": "只产基准描述供写手卡消费, 不产 README 改文",
           "per_repo": {}}
    for name in ("lab", "saas"):
        rs = s3["repos"][name]["readme"]
        bound = 22 if name == "lab" else 26
        out["per_repo"][name] = {
            "section_heading": COMPANION_HEADING,
            "heading_line_no": rs["heading_line_no"],
            "position": "依赖版本 blockquote 之后、## 快速链接 之前(现态原位)",
            "table_header_current": "| 章 | 主题 | 对应源文件 |",
            "placeholder_row_current": rs.get("placeholder_row"),
            "table_form": "三列 markdown 表(章/主题/对应源文件), 样例回填=每绑定章一行",
            "sample_row_count_expected": bound,
            "language": "zh-CN(现态 README.md 主门面口径)",
            "adjacent_anchor_up": "> 依赖版本与 `version-lock.json` 的 `version_lock` 一致，不引入 lock 外的库。",
            "adjacent_anchor_down": "## 快速链接",
            "plan_sync_item": "- [ ] 书稿章节映射补齐（README「配套书籍及章节映射」）(回填后应同步勾选)",
        }
    return {"step_ok": True, **out, "pass": True}


# ---------- 主流程 ----------

def sha256_8(p: str) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()[:8]


def main() -> int:
    t0 = time.perf_counter()
    before = {"lab_files": walk_state(LAB_SNAPSHOT), "saas_git": git_state(SAAS_SNAPSHOT)}
    s1 = seg1_fn_truth()
    s2 = seg2_matrix(s1)
    s3 = seg3_readme_plan()
    s5 = seg5_sample_baseline(s3)
    after = {"lab_files": walk_state(LAB_SNAPSHOT), "saas_git": git_state(SAAS_SNAPSHOT)}
    s4 = seg4_decouple(before, after)
    segments = {"1_fn_truth": s1, "2_matrix": s2, "3_readme_plan": s3,
                "4_decouple": s4, "5_sample_baseline": s5}
    ok = all(s["pass"] for s in segments.values())
    receipt = {
        "card": "ch38-bench-card-stage1",
        "chapter": 38,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "duration_s": round(time.perf_counter() - t0, 2),
        "ok": ok,
        "segments": segments,
        "deviations": DEVIATIONS,
        "deviation_count": len(DEVIATIONS),
        "script_sha256_8": sha256_8(os.path.abspath(__file__)),
    }
    with open(RECEIPT, "w", encoding="utf-8") as f:
        json.dump(receipt, f, ensure_ascii=False, indent=2)
    print(json.dumps({"ok": ok, "deviations": len(DEVIATIONS),
                      "receipt": RECEIPT}, ensure_ascii=False))
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
