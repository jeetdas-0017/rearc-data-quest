"""What non-technical users see must read Gold only, and match its columns."""
import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).parents[1]
GOLD = set(re.findall(r"VIEW gold\.(\w+)", (ROOT / "src/pipeline/gold.sql").read_text()))
DASHBOARD = json.loads((ROOT / "src/analytics/productivity.lvdash.json").read_text())


def test_dashboard_reads_gold_only():
    for dataset in DASHBOARD["datasets"]:
        query = "".join(dataset["queryLines"])
        tables = set(re.findall(r"(?:FROM|JOIN) (\w[\w.]*)", query))
        tables -= set(re.findall(r"WITH (\w+) AS", query))
        assert tables and tables <= GOLD


def test_genie_reads_gold_only():
    config = yaml.safe_load((ROOT / "resources/analytics/genie.yml").read_text())
    space = config["resources"]["genie_spaces"]["productivity_genie"]["serialized_space"]
    names = [table["identifier"] for table in space["data_sources"]["tables"]]
    assert names == sorted(names)
    for name in names:
        prefix, schema, table = name.rsplit(".", 2)
        assert schema == "gold" and table in GOLD
