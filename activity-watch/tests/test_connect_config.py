import os

import yaml

CONFIG_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "..",
    "redpanda-connect",
    "activity-archive.yaml",
)


def test_activity_archive_yaml_valid():
    with open(os.path.normpath(CONFIG_PATH), encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    assert "input" in config
    assert "output" in config
    assert config["input"]["redpanda"]["topics"] == ["activity"]
    schema = config["output"]["aws_s3"]["batching"]["processors"][0]["parquet_encode"]["schema"]
    names = [field["name"] for field in schema]
    assert "title_hash" in names
    assert "title_preview" in names
    assert "title" not in names
    assert "timestamp" in names
    assert "duration" in names
