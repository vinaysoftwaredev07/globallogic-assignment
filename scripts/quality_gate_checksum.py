from __future__ import annotations

import hashlib
import json
import re
import sys
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = ROOT / "src"
REPORTS_DIR = ROOT / "reports"

SCAN_EXTENSIONS = {".py", ".yml", ".yaml", ".ini", ".toml", ".md", ".properties"}
SCAN_FILENAMES = {"Dockerfile", "Makefile", ".env.example"}
SKIP_DIRS = {".git", ".venv", ".mypy_cache", ".pytest_cache", ".ruff_cache", "reports"}

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "embedded_url_credentials",
        re.compile(r"(?:amqp|postgresql(?:\+\w+)?)://[^/\s:$]+:[^/\s$@]+@"),
    ),
    (
        "compose_default_password",
        re.compile(r"\$\{[A-Z0-9_]*(?:PASS|PASSWORD|SECRET|TOKEN):-[^}]+\}"),
    ),
    (
        "hardcoded_password_assignment",
        re.compile(
            r"(?:POSTGRES_PASSWORD|RABBITMQ_DEFAULT_PASS|SONAR_ADMIN_PASSWORD|"
            r"SONAR_TOKEN)\s*[:=]\s*['\"]?(?!\$\{|REPLACE_WITH_)[A-Za-z0-9._/+=-]{3,}"
        ),
    ),
    (
        "private_key_header",
        re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    ),
    (
        "sonar_token_literal",
        re.compile(r"\bsqp_[A-Za-z0-9]{20,}\b"),
    ),
)


def _file_sha256(path: Path) -> str | None:
    if not path.exists():
        return None
    digest = hashlib.sha256()
    digest.update(path.read_bytes())
    return digest.hexdigest()


def _parse_coverage_line_rate(coverage_xml: Path) -> float | None:
    if not coverage_xml.exists():
        return None
    match = re.search(r'line-rate="([0-9.]+)"', coverage_xml.read_text(encoding="utf-8"))
    return round(float(match.group(1)) * 100.0, 2) if match else None


def _iter_repo_files() -> list[Path]:
    files: list[Path] = []
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file():
            continue
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if path == Path(__file__).resolve():
            continue
        if path.suffix in SCAN_EXTENSIONS or path.name in SCAN_FILENAMES:
            files.append(path)
    return files


def _audit_security_and_todos() -> tuple[list[str], list[str]]:
    secret_hits: list[str] = []
    todo_hits: list[str] = []
    for path in _iter_repo_files():
        rel = str(path.relative_to(ROOT))
        text = path.read_text(encoding="utf-8", errors="replace")
        for lineno, line in enumerate(text.splitlines(), start=1):
            if path.parent.name != "tests" and path.suffix == ".py" and "TODO" in line:
                todo_hits.append(f"{rel}:{lineno}")
            for rule_name, pattern in SECRET_PATTERNS:
                if pattern.search(line):
                    secret_hits.append(f"{rel}:{lineno} ({rule_name})")
    return secret_hits, todo_hits


def main() -> int:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    coverage_xml = REPORTS_DIR / "coverage.xml"
    ruff_json = REPORTS_DIR / "ruff.json"
    bandit_json = REPORTS_DIR / "bandit.json"

    coverage_pct = _parse_coverage_line_rate(coverage_xml)
    ruff_issues = len(json.loads(ruff_json.read_text("utf-8"))) if ruff_json.exists() else 0
    bandit_issues = (
        len(json.loads(bandit_json.read_text("utf-8")).get("results", []))
        if bandit_json.exists()
        else 0
    )
    secret_hits, todo_hits = _audit_security_and_todos()

    gate_passed = (
        ruff_issues == 0
        and bandit_issues == 0
        and len(secret_hits) == 0
        and len(todo_hits) == 0
        and (coverage_pct is None or coverage_pct >= 85.0)
    )

    source_hashes = {
        str(p.relative_to(ROOT)): _file_sha256(p) for p in sorted(SRC_DIR.rglob("*.py"))
    }
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "quality_gate": "PASSED" if gate_passed else "FAILED",
        "thresholds": {
            "ruff_errors_max": 0,
            "bandit_issues_max": 0,
            "hardcoded_secrets_max": 0,
            "todo_comments_max": 0,
            "min_coverage_pct": 85.0,
        },
        "metrics": {
            "coverage_pct": coverage_pct,
            "ruff_issues": ruff_issues,
            "bandit_issues": bandit_issues,
            "hardcoded_secret_hits": secret_hits,
            "todo_hits": todo_hits,
        },
        "artifacts_sha256": {
            "sonar_project_properties": _file_sha256(ROOT / "sonar-project.properties"),
            "coverage_xml": _file_sha256(coverage_xml),
            "ruff_json": _file_sha256(ruff_json),
            "bandit_json": _file_sha256(bandit_json),
            "sources": source_hashes,
        },
    }

    report_path = REPORTS_DIR / "quality-gate-checksum.json"
    encoded = json.dumps(report, indent=2, sort_keys=True).encode("utf-8")
    report_path.write_bytes(encoded)

    checksum = hashlib.sha256(encoded).hexdigest()
    checksum_path = REPORTS_DIR / "quality-gate.sha256"
    checksum_path.write_text(f"{checksum}  {report_path.name}\n", encoding="utf-8")

    print(
        f"Quality Gate: {report['quality_gate']} | coverage={coverage_pct}% | "
        f"ruff={ruff_issues} | bandit={bandit_issues} | "
        f"secrets={len(secret_hits)} | todos={len(todo_hits)}"
    )
    if secret_hits:
        print("Secret audit violations:", secret_hits)
    if todo_hits:
        print("TODO violations:", todo_hits)
    print(f"Checksum ({checksum_path}): {checksum}")
    return 0 if gate_passed else 1


if __name__ == "__main__":
    sys.exit(main())
