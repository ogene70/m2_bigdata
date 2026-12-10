import os
import sys

DASHBOARD_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "..",
    "dashboard-activity",
)
sys.path.insert(0, os.path.normpath(DASHBOARD_DIR))
from gold import load_gold_tables
sys.path.pop(0)


class FakeTable:
    def __init__(self, name):
        self.name = name

    def scan(self):
        return self

    def to_arrow(self):
        return self

    def to_pandas(self):
        return self.name


class FakeCatalog:
    def __init__(self):
        self.loaded_tables = []

    def load_table(self, identifier):
        self.loaded_tables.append(identifier)
        return FakeTable(identifier)


def test_dashboard_loads_only_gold_tables():
    catalog = FakeCatalog()

    tables = load_gold_tables(catalog)

    assert set(catalog.loaded_tables) == {
        "analytics.daily_app_usage",
        "analytics.window_usage",
        "analytics.daily_afk_summary",
    }
    assert set(tables) == {"daily_app_usage", "window_usage", "daily_afk_summary"}
    assert tables["daily_app_usage"] == "analytics.daily_app_usage"


def test_pyiceberg_s3_fileio_dependency_is_declared():
    requirements_path = os.path.join(DASHBOARD_DIR, "requirements.txt")

    with open(requirements_path, encoding="utf-8") as requirements_file:
        requirements = requirements_file.read().splitlines()

    assert any(requirement.strip().startswith("s3fs") for requirement in requirements)
