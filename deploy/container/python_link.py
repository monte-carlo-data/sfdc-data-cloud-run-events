"""The generic image's Python, started by an absolute path (deploy/container/Dockerfile).

Lambda sets its own PATH, so the entrypoint can't rely on the image's PATH to find python3.12.
Instead, /opt/sfdc-run-events/python links to the installation, or virtual environment, whose
bin/python3.12 the base image's own PATH finds at build time. Starting
/opt/sfdc-run-events/python/bin/python3.12 is then the same Python as python3.12 in the image: a
virtual environment stays one, because Python finds its pyvenv.cfg through the link.

  python_link.py create   in the base image, as its own user: writes the link under /tmp
  python_link.py check    run through the link in the final image: fails the build unless it is
                          still a link and gives the same Python as python3.12 on the PATH
"""

import os
import subprocess
import sys

BUILD_LINK = "/tmp/sfdc-run-events-python/python"
LINK = "/opt/sfdc-run-events/python"
PREFIXES = "import sys; print(sys.prefix); print(sys.base_prefix)"


def create() -> None:
    # sys.executable is the interpreter itself, also when python3.12 on the PATH is a shim script
    # (pyenv) that starts it.
    exe = sys.executable
    root = os.path.dirname(os.path.dirname(exe))
    in_bin = os.path.basename(os.path.dirname(exe)) == "bin"
    if not in_bin or not os.path.isfile(os.path.join(root, "bin", "python3.12")):
        sys.exit(f"python3.12 is {exe}; the generic target needs <installation>/bin/python3.12")
    os.makedirs(os.path.dirname(BUILD_LINK), exist_ok=True)
    if os.path.lexists(BUILD_LINK):
        os.remove(BUILD_LINK)
    os.symlink(root, BUILD_LINK)


def check() -> None:
    if not os.path.islink(LINK):
        sys.exit(f"{LINK} is not a link")
    out = subprocess.run(["python3.12", "-c", PREFIXES], capture_output=True, text=True, check=True)
    direct = out.stdout.splitlines()[:2]
    linked = [sys.prefix, sys.base_prefix]
    if [os.path.realpath(p) for p in direct] != [os.path.realpath(p) for p in linked]:
        sys.exit(
            f"{LINK}/bin/python3.12 is not the same Python as python3.12 on the PATH "
            f"(sys.prefix, sys.base_prefix: {linked} instead of {direct})"
        )


if __name__ == "__main__":
    {"create": create, "check": check}[sys.argv[1]]()
