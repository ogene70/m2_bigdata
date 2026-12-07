import os
import sys

DASHBOARD_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "..",
    "dashboard-activity",
)


def test_dashboard_app_imports():
    sys.path.insert(0, os.path.normpath(DASHBOARD_DIR))
    # Evite l'execution de Streamlit au niveau module en ne chargeant que la syntaxe.
    import ast

    path = os.path.join(DASHBOARD_DIR, "app.py")
    with open(path, encoding="utf-8") as handle:
        ast.parse(handle.read())
