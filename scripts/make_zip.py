"""Writes a zip of a directory with stable bytes: sorted entries, fixed timestamps and modes.

Usage: python make_zip.py <source dir> <output zip>
"""

import os
import sys
import zipfile

# The earliest date a zip entry can hold. Fixed so the archive does not depend on when or where
# the files were written.
FIXED_DATE = (1980, 1, 1, 0, 0, 0)


def main(src: str, out: str) -> None:
    paths = []
    for dirpath, dirnames, filenames in os.walk(src):
        dirnames.sort()
        for name in filenames:
            full = os.path.join(dirpath, name)
            paths.append((os.path.relpath(full, src).replace(os.sep, "/"), full))
    paths.sort()
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        for arcname, full in paths:
            info = zipfile.ZipInfo(arcname, date_time=FIXED_DATE)
            info.create_system = 3  # Unix, whatever the build host is
            info.external_attr = 0o100644 << 16  # regular file, rw-r--r--
            info.compress_type = zipfile.ZIP_DEFLATED
            with open(full, "rb") as f:
                zf.writestr(info, f.read(), compresslevel=9)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
