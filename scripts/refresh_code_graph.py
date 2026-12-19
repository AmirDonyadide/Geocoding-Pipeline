"""Build or incrementally refresh the Mac's private Graphify AST index."""

import json
import os
import stat
import subprocess
from pathlib import Path

from typing import Any

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "graphify-out"
RULES = ROOT / ".graphifyignore"


def check_tree(directory: Any, excluded: set[str]) -> None:
    # Graphify 0.9.130 follows file links even with directory following off.
    if directory.is_symlink():
        raise SystemExit("Refusing a linked graph input directory")
    for path in directory.iterdir():
        if path.name in {".graphifyignore", ".gitignore"}:
            raise SystemExit("Review nested ignore rules before indexing")
        if path.name.startswith(".") or path.name.casefold() in excluded:
            continue
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode):
            check_tree(path, excluded)
        elif path.suffix.lower() in {".py", ".cpp", ".sh"}:
            if not stat.S_ISREG(info.st_mode) or info.st_size > 1024 * 1024:
                raise SystemExit(
                    "Review linked, nonregular or oversized code before indexing"
                )


def main() -> None:
    os.umask(0o077)
    if any(p.is_symlink() for p in (RULES, ROOT / ".gitignore", OUT)):
        raise SystemExit("Refusing linked graph configuration or output")
    rules = RULES.read_text(encoding="utf-8").splitlines()
    if next((r for r in rules if r and not r.startswith("#")), None) != "*":
        raise SystemExit("Expected a deny-by-default .graphifyignore")
    excluded = {r[3:-1] for r in rules if r.startswith("**/") and r.endswith("/")}
    for tree in ("src", "scripts", "tests"):
        check_tree(ROOT / tree, excluded)

    if (OUT / "graph.json").exists():
        config = json.loads((OUT / ".graphify_build.json").read_text())
        if config.get("code_only") is not True or not (OUT / "manifest.json").is_file():
            raise SystemExit(
                "Review the existing graph's scope and manifest before reuse"
            )
        args = ["update", ".", "--no-cluster"]
    else:
        args = ["extract", ".", "--code-only", "--no-cluster", "--max-workers", "2"]

    # Do not inherit provider credentials, output redirects or force flags.
    env = {
        k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR") if k in os.environ
    }
    subprocess.run(["graphify", *args], cwd=ROOT, env=env, check=True)


if __name__ == "__main__":
    main()
