"""Builds docs/index.html from results.json: python -m tuning.page"""
import json
from pathlib import Path

ROOT = Path(__file__).parent.parent
RESULTS = ROOT / "results.json"
PAGE = ROOT / "docs" / "index.html"
TEMPLATE = Path(__file__).with_name("page_template.html")


def render(results: dict) -> str:
    payload = json.dumps(results).replace("<", "\\u003c")
    return TEMPLATE.read_text(encoding="utf-8").replace("__RESULTS__", payload)


if __name__ == "__main__":
    PAGE.write_text(render(json.loads(RESULTS.read_text(encoding="utf-8"))), encoding="utf-8")
    print(f"Saved {PAGE}")
