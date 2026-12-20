#!/usr/bin/env python3
"""
ALERTS BOT -- AI AGENT CONTEXT PACKER & FORENSIC AUDITOR
Audits /home/configurehnv/WSL_Backups/alerts for secret leaks, .env keys,
SQLite state-store health, requirements hygiene, and line-numbered source code.

Outputs:
  - AGENT_CONTEXT_PACK.md
  - llms.txt
"""

import argparse
import ast
import fnmatch
import math
import os
import re
import sqlite3
import subprocess
import sys
from datetime import datetime
from importlib import metadata as importlib_metadata
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_FILE = BASE_DIR / "AGENT_CONTEXT_PACK.md"
DEFAULT_LLMS_FILE = BASE_DIR / "llms.txt"

IGNORE_DIRS = {
    "__pycache__", ".git", ".venv", "venv", "env", ".mypy_cache", ".pytest_cache",
}
IGNORE_FILES = {
    "tree.txt", "AGENT_CONTEXT_PACK.md", "llms.txt",
}
TEXT_CONFIG_EXTS = {".sh", ".md", ".txt", ".yaml", ".yml", ".toml", ".ini", ".cfg", ".json", ".dockerfile"}
CORE_PACKAGES = ["requests", "python-dotenv", "azure-storage-blob"]

SECRET_RULES: list[tuple[str, re.Pattern[str], str]] = [
    (
        "Hardcoded Secret Assignment",
        re.compile(
            r"""(?i)\b(api[_-]?key|webhook[_-]?url|bot[_-]?token|access[_-]?token|auth[_-]?token|secret[_-]?key|password|connection[_-]?string)\b\s*[:=]\s*(['"])(?!<REDACTED)([^'"\r\n]{8,})\2"""
        ),
        r"\1 = \2<REDACTED_SECRET>\2",
    ),
    (
        "Discord Webhook URL",
        re.compile(r"https://(?:ptb\.|canary\.)?discord(?:app)?\.com/api/webhooks/\d+/[A-Za-z0-9_\-]+"),
        "<REDACTED_DISCORD_WEBHOOK>",
    ),
    (
        "Bearer / Bot Token Header",
        re.compile(r"(?i)\b((?:Bearer|Bot)\s+)(?!<REDACTED)[A-Za-z0-9\-._~+/]{16,}=*"),
        r"\1<REDACTED_TOKEN>",
    ),
    (
        "Provider Token",
        re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16})\b"),
        "<REDACTED_PROVIDER_TOKEN>",
    ),
]
QUOTED_STR_RE = re.compile(r"""(['"])([A-Za-z0-9+/=_\-]{28,})\1""")


def shannon_entropy(text: str) -> float:
    if not text:
        return 0.0
    counts: dict[str, int] = {}
    for ch in text:
        counts[ch] = counts.get(ch, 0) + 1
    n = len(text)
    return -sum((c / n) * math.log2(c / n) for c in counts.values())


def is_likely_secret(val: str) -> bool:
    if len(val) < 28 or val.startswith("<REDACTED") or "/" in val or " " in val:
        return False
    if re.fullmatch(r"[A-Z0-9_]+", val) or re.fullmatch(r"[a-z0-9_]+", val):
        return False
    if not (any(c.isdigit() for c in val) and any(c.isalpha() for c in val)):
        return False
    return shannon_entropy(val) > 4.25


def redact_secrets(text: str) -> str:
    if not text:
        return text
    for _, pat, repl in SECRET_RULES:
        text = pat.sub(repl, text)

    def _ent_repl(m: re.Match) -> str:
        q, val = m.group(1), m.group(2)
        return f"{q}<REDACTED_HIGH_ENTROPY>{q}" if is_likely_secret(val) else m.group(0)

    return QUOTED_STR_RE.sub(_ent_repl, text)


def run_git(args: list[str]) -> str:
    try:
        res = subprocess.run(["git", *args], cwd=str(BASE_DIR), capture_output=True, text=True, timeout=5)
        return res.stdout.strip() if res.returncode == 0 else ""
    except Exception:
        return ""


def load_gitignore(root: Path) -> list[str]:
    gi = root / ".gitignore"
    if not gi.exists():
        return []
    return [
        ln.strip().rstrip("/")
        for ln in gi.read_text(encoding="utf-8", errors="ignore").splitlines()
        if ln.strip() and not ln.strip().startswith(("#", "!"))
    ]


def is_ignored(rel: Path, is_dir: bool, gi_pats: list[str]) -> bool:
    posix = rel.as_posix()
    if rel.name in IGNORE_DIRS or rel.name in IGNORE_FILES:
        return True
    if any(p in IGNORE_DIRS for p in rel.parts):
        return True
    for pat in gi_pats:
        clean = pat.lstrip("/")
        if fnmatch.fnmatch(rel.name, clean) or fnmatch.fnmatch(posix, clean):
            return True
        if is_dir and fnmatch.fnmatch(f"{posix}/", f"{clean}/"):
            return True
    return False


def walk_files(root: Path, gi_pats: list[str]) -> list[Path]:
    out: list[Path] = []
    for cur, dirs, files in os.walk(root):
        cp = Path(cur)
        rel_c = cp.relative_to(root)
        dirs[:] = sorted(d for d in dirs if not is_ignored((rel_c / d) if rel_c != Path(".") else Path(d), True, gi_pats))
        for f in sorted(files):
            rf = (rel_c / f) if rel_c != Path(".") else Path(f)
            if not is_ignored(rf, False, gi_pats):
                out.append(cp / f)
    return out


def audit_secrets(root: Path, files: list[Path]) -> list[str]:
    alerts: list[str] = []
    gi = root / ".gitignore"
    if not gi.exists():
        alerts.append("**HYGIENE:** `.gitignore` is missing -- add `.env` and `*.db` before pushing to GitHub.")
    else:
        lines = [ln.strip() for ln in gi.read_text(encoding="utf-8", errors="ignore").splitlines()]
        if not any(ln in {".env", "*.env", ".env*"} for ln in lines):
            alerts.append("**HYGIENE:** `.env` is not listed in `.gitignore`.")

    for tracked in run_git(["ls-files"]).splitlines():
        if Path(tracked).name == ".env":
            alerts.append(f"**CRITICAL LEAK:** `{tracked}` is tracked by Git! Run `git rm --cached {tracked}`.")

    self_name = Path(__file__).name
    for fp in files:
        if fp.name == self_name or fp.suffix.lower() not in {".py", ".sh", ".json", ".yaml", ".yml", ".toml"}:
            continue
        rel = fp.relative_to(root).as_posix()
        raw = fp.read_text(encoding="utf-8", errors="ignore")
        for idx, ln in enumerate(raw.splitlines(), start=1):
            if ln.strip().startswith("#"):
                continue
            for name, pat, _ in SECRET_RULES:
                if pat.search(ln):
                    alerts.append(f"**SECRET ALERT (`{rel}` line {idx}):** {name} detected.")
    return alerts


def inspect_sqlite(root: Path) -> str:
    dbs = sorted(list(root.rglob("*.db")) + list(root.rglob("*.sqlite")))
    if not dbs:
        return "_No SQLite `.db`/`.sqlite` files found yet._"
    blocks: list[str] = []
    for db in dbs:
        rel = db.relative_to(root).as_posix()
        kb = round(db.stat().st_size / 1024, 1)
        try:
            with sqlite3.connect(db) as conn:
                tables = conn.execute("SELECT name, sql FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()
                rows_info = []
                for name, sql in tables:
                    cnt = conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
                    rows_info.append(f"-- {name} ({cnt:,} rows)\n{sql};")
                blocks.append(f"### `{rel}` ({kb} KB)\n```sql\n" + ("\n\n".join(rows_info) or "-- empty") + "\n```")
        except Exception as exc:
            blocks.append(f"### `{rel}` ({kb} KB) -- ERROR: `{exc}`")
    return "\n\n".join(blocks)


def inspect_env(root: Path) -> str:
    blocks: list[str] = []
    for name in [".env", ".env.example"]:
        ep = root / name
        if not ep.exists():
            continue
        keys = []
        for raw in ep.read_text(encoding="utf-8", errors="ignore").splitlines():
            ln = raw.strip()
            if not ln or ln.startswith("#") or "=" not in ln:
                continue
            k, v = ln.split("=", 1)
            keys.append(f"{k.strip()}={'<SET>' if v.strip() else '<EMPTY>'}")
        blocks.append(f"### `{name}` (Keys Only)\n```text\n" + ("\n".join(keys) or "(empty)") + "\n```")
    return "\n\n".join(blocks) or "_No `.env` file found._"


def analyze_python(py_files: list[Path], root: Path) -> tuple[str, list[str]]:
    rows = [
        "| Script | Entry | Third-Party Imports | Endpoints / APIs | Syntax / Issues |",
        "| :--- | :--- | :--- | :--- | :--- |",
    ]
    issues: list[str] = []
    stdlib = getattr(sys, "stdlib_module_names", set())

    for fp in py_files:
        rel = fp.relative_to(root).as_posix()
        src = fp.read_text(encoding="utf-8", errors="ignore")
        imports: set[str] = set()
        apis: set[str] = set()
        has_main = '__name__ == "__main__"' in src or "__name__ == '__main__'" in src
        file_issues: list[str] = []

        if "api.tomtom.com" in src:
            apis.add("tomtom-orbis")
        if "discord.com/api" in src or "webhooks" in src:
            apis.add("discord-api")
        if "blob.core.windows.net" in src or "BlobServiceClient" in src:
            apis.add("azure-blob")

        try:
            tree = ast.parse(src, filename=rel)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for a in node.names:
                        top = a.name.split(".")[0]
                        if top not in stdlib:
                            imports.add(top)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    top = node.module.split(".")[0]
                    if top not in stdlib:
                        imports.add(top)
                elif isinstance(node, ast.ExceptHandler) and node.type is None:
                    file_issues.append(f"bare except L{node.lineno}")
        except SyntaxError as exc:
            msg = f"SyntaxError L{exc.lineno}: {exc.msg}"
            file_issues.append(msg)
            issues.append(f"`{rel}` -- {msg}")

        rows.append(
            f"| `{rel}` | {'`__main__`' if has_main else 'Module'} | "
            f"{', '.join(f'`{i}`' for i in sorted(imports)) or '--'} | "
            f"{', '.join(f'`{a}`' for a in sorted(apis)) or '--'} | "
            f"{'; '.join(file_issues) or 'OK'} |"
        )
    return "\n".join(rows), issues


def main() -> None:
    parser = argparse.ArgumentParser(description="AI Agent Context Packer for Las Vegas Alerts Bot.")
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT_FILE))
    parser.add_argument("--strict-secrets", action="store_true")
    args = parser.parse_args()

    gi_pats = load_gitignore(BASE_DIR)
    all_files = walk_files(BASE_DIR, gi_pats)
    py_files = [p for p in all_files if p.suffix.lower() == ".py"]

    secret_alerts = audit_secrets(BASE_DIR, all_files)
    ast_table, code_issues = analyze_python(py_files, BASE_DIR)
    all_alerts = secret_alerts + code_issues

    pkg_vers = []
    for pkg in CORE_PACKAGES:
        try:
            pkg_vers.append(f"`{pkg}=={importlib_metadata.version(pkg)}`")
        except importlib_metadata.PackageNotFoundError:
            pkg_vers.append(f"`{pkg} (NOT INSTALLED)`")

    src_blocks = []
    for fp in py_files:
        if fp.name == Path(__file__).name:
            continue
        rel = fp.relative_to(BASE_DIR).as_posix()
        clean = redact_secrets(fp.read_text(encoding="utf-8", errors="ignore")).strip()
        numbered = "\n".join(f"{i:>4} | {ln}" for i, ln in enumerate(clean.splitlines(), start=1))
        src_blocks.append(f'<file path="{rel}" lines="{len(clean.splitlines())}">\n{numbered}\n</file>')

    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    md = [
        "# AI AGENT CONTEXT PACK -- LAS VEGAS TRAFFIC ALERTS BOT",
        f"Generated: `{now}` | Root: `{BASE_DIR}` | Python: `{sys.version.split()[0]}`",
        "",
        "## 0. Active Alerts & Secret Hygiene",
        "\n".join(f"- {a}" for a in all_alerts) if all_alerts else "_All secret and syntax checks passed._",
        "",
        "## 1. Environment & Packages",
        f"- **Packages:** {', '.join(pkg_vers)}",
        f"- **Git Branch:** `{run_git(['rev-parse', '--abbrev-ref', 'HEAD']) or 'N/A'}`",
        "",
        inspect_env(BASE_DIR),
        "",
        "## 2. AST Script & API Map",
        ast_table,
        "",
        "## 3. SQLite State Store Schema",
        inspect_sqlite(BASE_DIR),
        "",
        "## 4. Line-Numbered Python Source Code (Secret-Redacted)",
        "\n\n".join(src_blocks) if src_blocks else "_No Python scripts found yet._",
    ]

    out_path = Path(args.output).resolve()
    content = redact_secrets("\n\n".join(md) + "\n")
    out_path.write_text(content, encoding="utf-8")

    llms_content = (
        "# Las Vegas Traffic Alerts Bot\n\n"
        "> Real-time TomTom Orbis Maps V2 traffic incident monitor with SQLite deduplication and Discord webhook alerts.\n\n"
        "## Scripts\n"
        + "\n".join(f"- `{p.relative_to(BASE_DIR).as_posix()}`" for p in py_files if p.name != Path(__file__).name)
        + "\n"
    )
    DEFAULT_LLMS_FILE.write_text(llms_content, encoding="utf-8")

    print(f"[+] Wrote {out_path.name} ({round(len(content)/1024, 1)} KB | ~{len(content)//4:,} est. tokens)")
    print(f"[+] Wrote {DEFAULT_LLMS_FILE.name} | Alerts: {len(all_alerts)}")

    if args.strict_secrets and secret_alerts:
        sys.exit(1)


if __name__ == "__main__":
    main()
