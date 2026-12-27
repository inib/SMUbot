"""Inspect a committed v1 snapshot or test it with a disposable Docker database."""

import argparse
import ast
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FILES = {"requirements.txt", "bot/requirements.txt", "bot/commands.yml", "bot/messages.yml",
         "backend_app.py", "command_resolution.py", "template_vars.py"}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def snapshot(ref, dest):
    sha = git("rev-parse", "--verify", "--end-of-options", ref + "^{commit}").decode().strip()
    files = git("ls-tree", "-r", "--name-only", sha).decode().splitlines()
    count = 0
    for name in files:
        path = Path(name)
        if not (name in FILES or
                (path.parent.as_posix() in {"bot", "tests"} and path.suffix == ".py") or
                (path.parent.as_posix() in {"web/public", "queue_manager/public", "admin/public"}
                 and path.suffix in {".js", ".css", ".html"})):
            continue
        data = git("show", f"{sha}:{name}")
        if path.suffix == ".py":
            tree = ast.parse(data, filename=name)
            if name.startswith("tests/"):
                count += sum(isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                             and n.name.startswith("test_") for n in ast.walk(tree))
        target = dest / path
        target.parent.mkdir(exist_ok=True, parents=True)
        target.write_bytes(data)
    if not count or not all((dest / p).is_file() for p in FILES - {"command_resolution.py", "template_vars.py"}):
        raise ValueError("Not a supported SMUBot v1 snapshot")
    print(f"{ref} @ {sha[:12]}: {count} test methods found, Python syntax OK", flush=True)
    return sha


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ref", default="HEAD")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--docker", action="store_true", help="Build and run trusted revisions only")
    mode.add_argument("--ui", action="store_true", help="Run standalone UI tests from a trusted snapshot")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="smubot-tests-") as tmp:
        dest = Path(tmp)
        sha = snapshot(args.ref, dest)
        if args.ui:
            if not list((dest / "tests").glob("test_*_ui.py")):
                parser.error("No standalone UI tests at this revision")
            return subprocess.call([sys.executable, "-I", "-B", "-m", "unittest", "discover",
                                    "-s", "tests", "-p", "test_*_ui.py"], cwd=dest)
        if not args.docker:
            print("Inspection only. Use --docker to run the test suite.")
            return
        image = "smubot-legacy-tests:" + sha[:12]
        docker = ["docker", "--context", "desktop-linux" if sys.platform == "win32" else "default"]
        if subprocess.run([*docker, "info", "--format", "{{.ServerVersion}}"]).returncode:
            parser.exit(1, "Local Linux Docker engine unavailable. No tests started.\n")
        subprocess.run([*docker, "build", "-f", str(ROOT / "tools/legacy.Dockerfile"),
                        "-t", image, str(dest)], check=True)
        subprocess.run([*docker, "run", "--rm", "--network=none", "--read-only",
                        "--tmpfs", "/data:rw,mode=1777", "--tmpfs", "/tmp:rw,mode=1777",
                        image], check=True)


if __name__ == "__main__":
    sys.exit(main())
