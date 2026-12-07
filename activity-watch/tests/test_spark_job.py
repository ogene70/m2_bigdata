import os
import py_compile

JOB_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "..",
    "spark",
    "jobs",
    "ingest-activity.py",
)


def test_ingest_activity_compiles():
    py_compile.compile(os.path.normpath(JOB_PATH), doraise=True)
