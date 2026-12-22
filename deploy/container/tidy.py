"""Tidies an installed tree the way scripts/build.sh tidies the zip, using only Python.

Removes console scripts (bin/) and their RECORD lines, removes __pycache__ folders, and makes every
file readable (and every folder searchable) by all users and writable only by the owner: Lambda runs
the function as a user other than root. Used by deploy/container/Dockerfile, whose base images may
not have find or sed.

Usage: python tidy.py <folder>
"""

import os
import shutil
import sys


def main(root: str) -> None:
    shutil.rmtree(os.path.join(root, "bin"), ignore_errors=True)
    for dirpath, dirnames, filenames in os.walk(root):
        for name in [d for d in dirnames if d == "__pycache__"]:
            shutil.rmtree(os.path.join(dirpath, name))
            dirnames.remove(name)
        if dirpath.endswith(".dist-info") and "RECORD" in filenames:
            path = os.path.join(dirpath, "RECORD")
            with open(path, newline="") as f:
                lines = f.readlines()
            kept = [line for line in lines if not line.startswith(("../../bin/", "bin/"))]
            if kept != lines:
                with open(path, "w", newline="") as f:
                    f.writelines(kept)
    for dirpath, dirnames, filenames in os.walk(root):
        os.chmod(dirpath, 0o755)
        for name in filenames:
            path = os.path.join(dirpath, name)
            mode = os.stat(path).st_mode
            os.chmod(path, 0o755 if mode & 0o111 else 0o644)


if __name__ == "__main__":
    main(sys.argv[1])
