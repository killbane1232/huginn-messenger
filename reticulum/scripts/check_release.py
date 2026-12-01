"""Validate the independent release version and, optionally, tag ancestry."""
import argparse
import ast
from pathlib import Path
import re
import subprocess
import tomllib

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser()
parser.add_argument("--tag")
parser.add_argument("--branch", default="origin/reticulum")
args = parser.parse_args()
version = (root / "VERSION").read_text().strip()
if not re.fullmatch(r"\d+\.\d+\.\d+", version):
    raise SystemExit("VERSION must be X.Y.Z")
project = tomllib.loads((root / "pyproject.toml").read_text())
tree = ast.parse((root / "src/huginn_rns/__init__.py").read_text())
runtime_version = next(ast.literal_eval(node.value) for node in tree.body
                       if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "__version__" for target in node.targets))
if project["project"]["version"] != version or runtime_version != version:
    raise SystemExit("VERSION, package and runtime versions must match")
if args.tag:
    if args.tag != "rns-v" + version:
        raise SystemExit("tag must equal rns-v" + version)
    subprocess.run(["git", "merge-base", "--is-ancestor", "HEAD", args.branch], cwd=root, check=True)
print("RNS release version verified:", version)
