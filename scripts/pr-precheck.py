#!/usr/bin/env python3
"""Run static checks for the changes in a Unified Query worktree."""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GIT = ("git", "--no-optional-locks")
DIFF = (*GIT, "diff", "--no-ext-diff", "--no-textconv")
LANGUAGE_FILES = {"scripts": {".py", ".sh"}, "python": {".py"}, "go": {".go"}}
PYTHON_PROJECT = Path("python/pyproject.toml")
LOCK_INPUTS = {PYTHON_PROJECT, Path("python/uv.lock")}
SIGN_OFF = re.compile(r"[^<>\s][^<>\r\n]*\s+<[^<>@\s]+@[^<>@\s]+>")


def git_output(*args: str) -> bytes:
    return subprocess.check_output([*GIT, *args], cwd=ROOT)


def run(*command: str, cwd: Path = ROOT) -> None:
    subprocess.run(command, cwd=cwd, check=True)


def resolve_base(ref: str) -> tuple[str, str]:
    top_level = Path(os.fsdecode(git_output("rev-parse", "--show-toplevel").rstrip(b"\n")))
    if top_level.resolve() != ROOT or not (ROOT / "pom.xml").is_file():
        raise ValueError("run the precheck from a Unified Query checkout")
    try:
        target = git_output("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").decode().strip()
    except subprocess.CalledProcessError as error:
        raise ValueError(f"base {ref!r} is unavailable, select an existing target with --base") from error
    try:
        base = git_output("merge-base", target, "HEAD").decode().strip()
    except subprocess.CalledProcessError as error:
        raise ValueError(f"base {ref!r} and HEAD have no available merge base") from error
    return target, base


def paths_from_git(*args: str) -> set[Path]:
    return {Path(os.fsdecode(path)) for path in git_output(*args).split(b"\0") if path}


def is_language_file(path: Path) -> bool:
    return path.suffix in LANGUAGE_FILES.get(path.parts[0], ())


def changed_paths(base: str) -> tuple[list[Path], list[Path]]:
    if paths_from_git("diff", "--name-only", "--diff-filter=U", "-z", "--"):
        raise ValueError("resolve unmerged paths before running the precheck")
    diff_paths = ("diff", "--name-only", "--no-renames", "-z")
    committed = paths_from_git(*diff_paths, base, "HEAD", "--")
    staged = paths_from_git(*diff_paths, "--cached", "HEAD", "--")
    unstaged = paths_from_git(*diff_paths, "--")
    untracked = paths_from_git("ls-files", "--others", "--exclude-standard", "-z")

    # Syntax and format tools read files from disk. Guard against checking a
    # different version of a file that is already part of the proposed change.
    candidate = committed | staged
    mixed_paths = {path for path in candidate & unstaged if is_language_file(path)}
    working_changes = unstaged | untracked
    if candidate & LOCK_INPUTS:
        mixed_paths.update(LOCK_INPUTS & working_changes)
    elif any(path.parts[0] == "python" and is_language_file(path) for path in candidate):
        mixed_paths.update({PYTHON_PROJECT} & working_changes)
    if mixed_paths:
        paths = ", ".join(repr(str(path)) for path in sorted(mixed_paths))
        raise ValueError(f"checked paths differ from the index: {paths}. Stage the intended versions first.")

    return sorted(candidate | working_changes), sorted(untracked)


def is_regular_file(path: Path) -> bool:
    return not (ROOT / path).is_symlink() and (ROOT / path).is_file()


def check_diff(base: str, untracked: list[Path]) -> None:
    for args in (("--cached", base), (base,)):
        run(*DIFF, "--check", *args, "--")
    for path in untracked:
        if not is_regular_file(path):
            continue
        # --no-index returns 1 for a clean diff that still contains changes.
        result = subprocess.run(
            [*DIFF, "--no-index", "--check", "--", os.devnull, str(path)],
            cwd=ROOT,
        )
        if result.returncode not in (0, 1):
            raise ValueError(f"git diff --check failed for {str(path)!r}")


def check_sign_offs(target: str) -> None:
    commits = git_output(
        "log", "--no-merges", "--format=%H%x00%(trailers:key=Signed-off-by,valueonly,separator=%x1f,unfold=true)",
        f"{target}..HEAD", "--",
    ).decode(errors="replace")
    missing = []
    for line in commits.split("\n"):
        if not line:
            continue
        commit, sign_offs = line.split("\0", 1)
        if not any(SIGN_OFF.fullmatch(value.strip()) for value in sign_offs.split("\x1f")):
            missing.append(commit[:12])
    if missing:
        raise ValueError(f"missing a valid Signed-off-by trailer: {', '.join(missing)}")
    if not commits:
        print("  No branch commits to check.")


def check_script_syntax(paths: list[Path]) -> None:
    for path in paths:
        if path.suffix == ".sh":
            run("bash", "-n", "--", str(path))
        else:
            try:
                compile((ROOT / path).read_bytes(), str(path), "exec", dont_inherit=True)
            except SyntaxError as error:
                raise ValueError(f"{path}:{error.lineno}: {error.msg}") from error


def check_go_format(paths: list[Path]) -> None:
    unformatted = subprocess.check_output(["gofmt", "-l", *(f"./{path}" for path in paths)], cwd=ROOT)
    if unformatted:
        raise ValueError(f"run gofmt on these files:\n{os.fsdecode(unformatted).rstrip()}")


def run_check(label: str, verify: Callable[[], None]) -> bool:
    print(f"\n=== {label} ===", flush=True)
    try:
        verify()
    except subprocess.CalledProcessError as error:
        print(f"FAIL: {error.cmd[0]} exited with status {error.returncode}", flush=True)
        return False
    except (OSError, ValueError) as error:
        print(f"FAIL: {error}", flush=True)
        return False
    print("PASS", flush=True)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="origin/master", help="local target ref (default: %(default)s)")
    args = parser.parse_args()

    try:
        target, base = resolve_base(args.base)
        changed, untracked = changed_paths(base)
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1

    print(f"Unified Query precheck against {args.base} (merge base {base[:12]}, {len(changed)} changed paths)")
    results = [
        run_check("Git whitespace and conflict markers", lambda: check_diff(base, untracked)),
        run_check("Commit sign-offs", lambda: check_sign_offs(target)),
    ]

    files = [path for path in changed if is_language_file(path) and is_regular_file(path)]
    scripts = [path for path in files if path.parts[0] == "scripts"]
    python_files = [str(path.relative_to("python")) for path in files if path.parts[0] == "python"]
    go_files = [path for path in files if path.parts[0] == "go"]
    if scripts:
        results.append(run_check("Tooling script syntax", lambda: check_script_syntax(scripts)))
    if python_files:
        results.append(run_check("Python Ruff", lambda: run(
            "uv", "run", "--locked", "--no-sync", "--offline", "--no-python-downloads",
            "ruff", "check", "--no-fix", "--no-cache", "--", *python_files, cwd=ROOT / "python",
        )))
    if LOCK_INPUTS.intersection(changed):
        results.append(run_check("Python lockfile", lambda: run(
            "uv", "lock", "--check", "--offline", "--no-python-downloads", cwd=ROOT / "python",
        )))
    if go_files:
        results.append(run_check("Go formatting", lambda: check_go_format(go_files)))

    failures = results.count(False)
    print(f"\nPrecheck {'FAILED' if failures else 'PASSED'} ({len(results) - failures}/{len(results)} checks passed).")
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
