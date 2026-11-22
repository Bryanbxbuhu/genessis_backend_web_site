#!/usr/bin/env python3
"""Write compose.rendered.yml: docker-compose.yml with its init files inlined.

The API accepts a single compose file, so each `configs.<name>.file` becomes
`configs.<name>.content`. Every `$` in the inlined files is doubled so Compose
does not treat SQL dollar quoting or shell variables as interpolation.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def render(compose_path: Path = HERE / "docker-compose.yml") -> str:
    text = compose_path.read_text(encoding="utf-8")

    def inline(match: re.Match) -> str:
        indent, rel = match.group(1), match.group(2)
        body = (compose_path.parent / rel).read_text(encoding="utf-8-sig")
        body = body.replace("\r\n", "\n").replace("$", "$$")
        pad = indent + "  "
        lines = "\n".join(pad + line if line else "" for line in body.rstrip("\n").split("\n"))
        return f"{indent}content: |\n{lines}"

    rendered, count = re.subn(r"^(\s+)file: (\S+)$", inline, text, flags=re.M)
    if count == 0:
        raise SystemExit("no config files found to inline")
    return rendered


RENDERED = HERE / "compose.rendered.yml"

if __name__ == "__main__":
    # Hostinger's API caps inline compose content at 8192 characters, so the
    # rendered file is committed and deployed by its raw GitHub URL at a commit.
    RENDERED.write_text(render(), encoding="utf-8", newline="\n")
    print(f"wrote {RENDERED.relative_to(HERE.parents[1])}")
