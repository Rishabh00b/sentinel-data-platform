"""Real process restart with the same database and retried payment ID."""
from datetime import datetime, timezone
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest

import httpx
from sentinel.simulate import events

class Recovery(unittest.TestCase):
    def test_retry_after_abrupt_stop(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket() as probe:
            probe.bind(("127.0.0.1",0))
            port = probe.getsockname()[1]
            probe.close()
            env = dict(os.environ, SENTINEL_DB=str(Path(directory)/"restart.db"))
            env.pop("DATABASE_URL", None)
            event = next(events(11,datetime(2026,1,1,tzinfo=timezone.utc)))
            replies = []
            with httpx.Client(base_url=f"http://127.0.0.1:{port}",trust_env=False) as client:
                for _ in range(2):
                    process = subprocess.Popen([sys.executable,"-m","uvicorn","sentinel.api:app",
                        "--port",str(port)],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                    try:
                        for attempt in range(100):
                            try:
                                client.get("/health").raise_for_status()
                                break
                            except httpx.TransportError:
                                time.sleep(.05)
                        response = client.post("/transactions",json=event)
                        response.raise_for_status()
                        replies.append(response.json())
                        self.assertEqual(client.get("/analytics/overview").json()[0]["payments"],1)
                    finally:
                        process.kill()
                        process.wait(timeout=10)
            self.assertEqual(replies[0],replies[1])
