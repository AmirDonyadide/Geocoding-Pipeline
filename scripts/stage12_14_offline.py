"""Checkout-only launcher. Bind the original B2 reader before any project imports."""

from __future__ import annotations

import argparse
import io
import os
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

PRODUCER = "de1f1cbfe276ed268be7bb689221647628f110de"
TREE = "c7dfadd802842166dd77747a1d81da12d0359f77"
REPO = Path(__file__).resolve().parents[1]


def project(dest: Path) -> None:
    """Extract the exact local producer. Never import code from an evidence path."""

    def git(*args: str) -> bytes:
        return subprocess.check_output(
            ["git", "--no-replace-objects", *args],
            cwd=REPO,
            env={**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_ALLOW_PROTOCOL": ""},
        )

    if git("rev-parse", PRODUCER + "^{tree}").decode().strip() != TREE:
        raise ValueError("PRODUCER_TREE")
    data = git("archive", "--format=tar", PRODUCER, "docs", "src", "tests", "scripts")
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        for member in archive:
            if member.isdir():
                continue
            if (
                not member.isfile()
                or Path(member.name).is_absolute()
                or ".." in Path(member.name).parts
            ):
                raise ValueError("PRODUCER_ENTRY")
            target = dest / member.name
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            source = archive.extractfile(member)
            if source is None:
                raise ValueError("PRODUCER_FILE")
            with source, target.open("xb") as out:
                shutil.copyfileobj(source, out)


def workspace(run: Path) -> Path:
    """Reject immutable inputs and prior outputs before creating even scratch."""
    root = run.absolute()
    parent = root.parent
    if (
        "holdout" in str(root).casefold()
        or root.parts[1:2] in [("panfs",), ("work",), ("scratch",)]
        or root != root.resolve()
    ):
        raise ValueError("OFFLINE_PATH")
    reserved = {
        "stage12-local-19.5k3xsaij",
        "stage13-offline-20.jvxzdtlh",
        "stage14-engineering.vxhrznz5",
    }
    if any(p.casefold() in reserved for p in root.parts):
        raise ValueError("OUTPUT_OVERLAP")
    for folder in root.parents:
        if any(
            os.path.lexists(folder / mark)
            for mark in ("_COMMITTED", "receipt.json", ".git")
        ):
            raise ValueError("IMMUTABLE_PARENT")
    info = parent.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or stat.S_IMODE(info.st_mode) != 0o700
        or info.st_uid != os.geteuid()
    ):
        raise ValueError("PRIVATE_PARENT")
    return parent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("demo", "verify"))
    parser.add_argument(
        "--case", choices=("direct", "reuse", "controls", "all"), default="all"
    )
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument(
        "--evidence",
        type=Path,
        default=Path.home() / "Documents/Codex/safe-geocoding-v01-evidence",
    )
    parser.add_argument("--sha256")
    args = parser.parse_args()
    if (args.action == "verify") != (args.sha256 is not None):
        parser.error("verify requires the separately saved receipt SHA-256")
    if os.environ.get("PROJ_NETWORK") != "OFF":
        parser.error("set PROJ_NETWORK=OFF")
    # Keep Stage 12's full-tree fingerprint and historical imports intact.
    # Only the new consumer lives in the successor checkout.
    parent = workspace(args.run_dir)
    with tempfile.TemporaryDirectory(prefix="s12-original-", dir=parent) as temp:
        os.environ["TMPDIR"] = temp
        producer = Path(temp).resolve()
        project(producer)
        sys.path[:0] = [str(producer / d) for d in ("scripts", "src", "tests")]
        import safe_geocoding_pipeline as package

        if not Path(package.__file__).is_relative_to(producer):
            raise ValueError("IMPORT_ROOT")
        package.__path__.append(str(REPO / "src/safe_geocoding_pipeline"))
        from stage14_occurrences import execute

        execute(args, PRODUCER, TREE)


if __name__ == "__main__":
    os.umask(0o077)
    main()
