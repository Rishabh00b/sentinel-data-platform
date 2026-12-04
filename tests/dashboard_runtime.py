"""Exercise the actual overview and historical pages with Streamlit's test runner."""
from pathlib import Path
from streamlit.testing.v1 import AppTest

page = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "sentinel/dashboard.py"),default_timeout=15).run()
assert not page.exception
assert page.metric[0].value == "4", page.metric
page.sidebar.radio[0].set_value("Historical model").run()
assert not page.exception
assert page.metric[0].value == "2,641"

from runpy import run_path
run_path(str(Path(__file__).with_name("dashboard_chart_runtime.py")))
