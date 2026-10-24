#!/usr/bin/env python3
"""
check_fixtures.py - run build_one() on a good submission and on deliberately
broken ones, and check each ends where it should.

    python build-pipeline/check_fixtures.py               # every case (needs Docker + the base image)
    python build-pipeline/check_fixtures.py --no-docker   # only cases that fail before the Docker build
    python build-pipeline/check_fixtures.py good crashes  # just these cases

Each case copies participant-bundle/, changes something, commits it to a
throwaway local git repo, and builds that commit. Nothing is pushed.
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

from build_one import DEFAULT_BASE_IMAGE, DEFAULT_BUNDLE_DIR, build_one

TEMPLATE_STRATEGY = """\
    if obs.to_call == 0:
        return Action.CHECK_CALL
    return Action.FOLD
"""
TEMPLATE_PORT_LINE = 'port = int(os.environ.get("PORT", "5008"))'
TEMPLATE_IMPORTS = "from game import Action, AgentConfig, HandResult, Observation, Street\n"


def replace(path: str, old: str, new: str) -> Callable[[Path], None]:
    def mutate(src: Path) -> None:
        text = (src / path).read_text()
        assert old in text, f"fixture is stale: {old!r} not found in {path}"
        (src / path).write_text(text.replace(old, new, 1))
    return mutate


def append(path: str, text: str) -> Callable[[Path], None]:
    def mutate(src: Path) -> None:
        with open(src / path, "a") as f:
            f.write(text)
    return mutate


def remove(path: str) -> Callable[[Path], None]:
    return lambda src: (src / path).unlink()


def move_into_subfolder(src: Path) -> None:
    sub = src / "bot"
    sub.mkdir()
    for item in list(src.iterdir()):
        if item != sub:
            shutil.move(str(item), str(sub / item.name))


@dataclass
class Case:
    name: str
    expect_status: str
    expect_step: str
    mutate: Optional[Callable[[Path], None]] = None
    repo: Optional[str] = None   # use this instead of the fixture repo
    sha: Optional[str] = None    # use this instead of the fixture commit

    @property
    def needs_docker(self) -> bool:
        return self.expect_step not in ("validate", "fetch", "check")


CASES = [
    Case("good", "passed", "done"),
    Case("short-sha", "failed", "validate", sha="abc1234"),
    Case("not-github", "failed", "fetch", repo="https://gitlab.com/someone/bot"),
    Case("unknown-commit", "failed", "fetch", sha="0123456789abcdef0123456789abcdef01234567"),
    Case("missing-agent", "failed", "check", remove("agent.py")),
    Case("bot-in-subfolder", "failed", "check", move_into_subfolder),
    Case("hardcoded-port", "failed", "check", replace("agent.py", TEMPLATE_PORT_LINE, "port = 5008")),
    Case("disallowed-package", "failed", "build", append("requirements.txt", "torch\n")),
    Case("import-error", "failed", "smoke", replace("agent.py", TEMPLATE_IMPORTS, TEMPLATE_IMPORTS + "import torch\n")),
    Case("slow-startup", "failed", "smoke", replace("agent.py", TEMPLATE_IMPORTS, TEMPLATE_IMPORTS + "import time; time.sleep(25)\n")),
    Case("crashes", "failed", "smoke", replace("agent.py", TEMPLATE_STRATEGY, '    raise RuntimeError("boom")\n')),
    Case("illegal-action", "failed", "smoke", replace("agent.py", TEMPLATE_STRATEGY, '    return "BANANA"\n')),
]


def git(repo: Path, *args: str) -> str:
    cmd = ["git", "-C", str(repo), "-c", "user.name=fixture", "-c", "user.email=fixture@example.com", *args]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


def make_repo(case: Case, bundle: Path, root: Path) -> tuple[str, str]:
    """Commit a (possibly broken) copy of the bundle; return (repo path, sha)."""
    repo = root / case.name
    shutil.copytree(bundle, repo, ignore=shutil.ignore_patterns("venv", ".venv", "__pycache__",
                                                                 ".pytest_cache", ".DS_Store"))
    if case.mutate:
        case.mutate(repo)
    git(repo, "init", "-q")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", f"fixture {case.name}")
    return str(repo), git(repo, "rev-parse", "HEAD")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("cases", nargs="*", help="case names (default: all)")
    p.add_argument("--no-docker", action="store_true", help="skip cases that need Docker")
    p.add_argument("--base-image", default=DEFAULT_BASE_IMAGE)
    p.add_argument("--bundle-dir", type=Path, default=DEFAULT_BUNDLE_DIR)
    p.add_argument("-v", "--verbose", action="store_true", help="print each result's log tail")
    args = p.parse_args()

    unknown = set(args.cases) - {c.name for c in CASES}
    if unknown:
        p.error(f"unknown cases: {', '.join(sorted(unknown))}")
    cases = [c for c in CASES if (not args.cases or c.name in args.cases)
             and not (args.no_docker and c.needs_docker)]

    rows, failures = [], 0
    with tempfile.TemporaryDirectory(prefix="heads-up-fixtures-") as tmp:
        for case in cases:
            repo, sha = make_repo(case, args.bundle_dir, Path(tmp))
            result = build_one(f"fixture-{case.name}", case.repo or repo, case.sha or sha,
                               base_image=args.base_image, registry=None, bundle_dir=args.bundle_dir,
                               allow_local=True)
            ok = (result.status, result.step) == (case.expect_status, case.expect_step)
            failures += not ok
            rows.append((case.name, f"{case.expect_status}@{case.expect_step}",
                         f"{result.status}@{result.step}", "ok" if ok else "MISMATCH",
                         (result.message.splitlines() or [""])[0]))
            if args.verbose or not ok:
                print(f"\n--- {case.name}: {result.message}\n{result.log_tail}\n", file=sys.stderr)
            if result.status == "passed" and result.local_tag:
                subprocess.run(["docker", "image", "rm", "-f", result.local_tag], capture_output=True)

    widths = [max(len(r[i]) for r in rows + [("case", "expected", "got", "", "")]) for i in range(4)]
    print()
    for row in [("case", "expected", "got", "", "message")] + rows:
        print("  ".join(cell.ljust(w) for cell, w in zip(row[:4], widths)) + "  " + row[4][:90])
    print(f"\n{len(rows) - failures}/{len(rows)} cases as expected")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
