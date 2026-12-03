"""Emit deterministic fictional payment events to the local service."""
import argparse
from datetime import datetime, timedelta, timezone
import random
import time
from uuid import UUID

import httpx

def events(seed, start):
    rng = random.Random(f"{seed}:{start.isoformat()}")
    index = 0
    while True:
        yield dict(id=str(UUID(int=rng.getrandbits(128))), account=f"A{rng.randrange(2000)}",
                   method=rng.choice(["UPI","CARD","TRANSFER","WALLET"]),
                   amount_paise=rng.randint(1, 20000000 if rng.random()<0.02 else 200000),
                   occurred_at=(start + timedelta(seconds=index)).isoformat())
        index += 1

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--count", type=int, default=100, help="0 streams continuously")
    parser.add_argument("--rate", type=float, default=10)
    parser.add_argument("--start", type=datetime.fromisoformat)
    args = parser.parse_args()
    if args.count < 0 or args.rate <= 0 or (args.start and args.start.tzinfo is None):
        parser.error("Use a nonnegative count, positive rate, and timezone-aware start")
    sequence = events(args.seed, args.start or datetime.now(timezone.utc))
    with httpx.Client(trust_env=False, base_url="http://127.0.0.1:8000") as client:
        sent = 0
        while args.count == 0 or sent < args.count:
            client.post("/transactions", json=next(sequence)).raise_for_status()
            sent += 1
            time.sleep(1 / args.rate)

if __name__ == "__main__":
    main()
