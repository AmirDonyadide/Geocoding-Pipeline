"""Local tooling checks with an isolated, entirely synthetic checkout."""

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    root = Path(__file__).resolve().parents[1]
    for folder in ("src", "tests", "scripts"):
        (tmp_path / folder).mkdir()
    for file in (".gitignore", ".graphifyignore", "scripts/refresh_code_graph.py"):
        shutil.copyfile(root / file, tmp_path / file)
    return tmp_path


def refresh(checkout: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "scripts/refresh_code_graph.py"],
        cwd=checkout,
        capture_output=True,
        text=True,
        timeout=60,
    )


@pytest.mark.parametrize("risk", ["link", "oversize", "override", "mixed"])
def test_refuse_unsafe_refresh(checkout: Path, risk: str) -> None:
    code = checkout / "src/module.py"
    out = checkout / "graphify-out"
    if risk == "link":
        code.symlink_to(checkout / ".gitignore")
    elif risk == "oversize":
        code.write_bytes(b" " * (1024 * 1024 + 1))
    elif risk == "override":
        (checkout / "src/.graphifyignore").write_text("!*.py")
    else:
        out.mkdir()
        (out / "graph.json").write_text("{}")
        (out / ".graphify_build.json").write_text('{"code_only":false}')
        (out / "manifest.json").write_text("{}")
    result = refresh(checkout)
    assert result.returncode != 0
    assert result.stderr.startswith("Review ")
    if risk == "mixed":
        assert (out / "graph.json").read_text() == "{}"
    else:
        assert not out.exists()


@pytest.mark.skipif(shutil.which("graphify") is None, reason="local Graphify CLI only")
def test_local_ast_scope_and_update(checkout: Path) -> None:
    for file in (
        "data/example.py",
        "src/controlled/example.py",
        "src/.hidden.py",
        "src/secret.cpp",
        "scripts/credentials.sh",
        "scripts/logs/example.py",
        "tests/fixtures/example.py",
        "tests/generated/example.py",
        "tests/example.csv",
    ):
        path = checkout / file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("def excluded(): pass\n")

    out = checkout / "graphify-out"
    for name in ("before_change", "after_change"):
        (checkout / "src/module.py").write_text(f"def {name}(): pass\n")
        result = refresh(checkout)
        assert result.returncode == 0, result.stderr
        assert json.loads((out / ".graphify_build.json").read_text())["code_only"]
        assert set(json.loads((out / "manifest.json").read_text())) == {
            "scripts/refresh_code_graph.py",
            "src/module.py",
        }
        graph = json.loads((out / "graph.json").read_text())
        assert any(name in n["label"] for n in graph["nodes"])
