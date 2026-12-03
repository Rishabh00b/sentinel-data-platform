"""Exercise the actual overview and historical pages with Streamlit's test runner."""
from streamlit.testing.v1 import AppTest

page = AppTest.from_file("sentinel/dashboard.py",default_timeout=15).run()
assert not page.exception
assert page.metric[0].value == "4", page.metric
page.sidebar.radio[0].set_value("Historical model").run()
assert not page.exception
assert page.metric[0].value == "2,641"
