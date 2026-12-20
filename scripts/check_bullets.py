"""Fail if a number in docs/RESUME_BULLETS.md does not appear verbatim in RESULTS.md."""

import re
import sys
from pathlib import Path

NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")


def main() -> int:
    """Exit 1 if any number in the resume bullets is missing from RESULTS.md."""
    results = Path("RESULTS.md").read_text()
    bullets = [
        ln for ln in Path("docs/RESUME_BULLETS.md").read_text().splitlines() if ln.startswith("- ")
    ]
    missing = sorted({n for ln in bullets for n in NUMBER.findall(ln) if n not in results})
    for n in missing:
        print(f"not in RESULTS.md: {n}")
    print(f"checked {len(bullets)} bullets: {'OK' if not missing else 'FAIL'}")
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
