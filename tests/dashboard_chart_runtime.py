"""Check the feature ablation encoding passed to Streamlit."""
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "sentinel/dashboard.py"), default_timeout=15).run()
with patch("streamlit.vega_lite_chart") as chart:
    app.sidebar.radio[0].set_value("Historical model").run()
assert not app.exception
chart.assert_called_once()
data, spec = chart.call_args.args
assert data["Average precision"].between(0, 1).all()
encoding = spec["encoding"]
assert encoding["xOffset"]["field"] == "Features"
assert encoding["x"]["field"] == "Model"
assert encoding["y"]["stack"] is None
assert encoding["y"]["scale"]["domain"] == [0, 1]
