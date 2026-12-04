"""Emit deterministic fictional payment events to the local service."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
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

def scenarios(sequence, seed, duplicate, invalid, delayed):
    noise = random.Random(f"scenarios:{seed}")
    for event in sequence:
        event = event.copy()
        if noise.random() < delayed:
            stamp = datetime.fromisoformat(event["occurred_at"])
            event["occurred_at"] = (stamp - timedelta(seconds=noise.randint(5,120))).isoformat()
        if noise.random() < invalid:
            event["amount_paise"] = 0
        yield event
        if noise.random() < duplicate:
            yield event.copy()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--count", type=int, default=100, help="0 streams continuously")
    parser.add_argument("--rate", type=float, default=10)
    parser.add_argument("--start", type=datetime.fromisoformat)
    parser.add_argument("--duplicate-probability", type=float, default=0)
    parser.add_argument("--invalid-probability", type=float, default=0)
    parser.add_argument("--delay-probability", type=float, default=0)
    parser.add_argument("--burst-size", type=int, default=1)
    parser.add_argument("--jsonl", action="store_true", help="Write a historical batch to stdout")
    parser.add_argument("--with-entities", action="store_true")
    args = parser.parse_args()
    probabilities = [args.duplicate_probability, args.invalid_probability, args.delay_probability]
    if not all(0 <= value <= 1 for value in probabilities) or args.burst_size < 1:
        parser.error("Probabilities must be in [0,1] and burst size must be positive")
    if args.count < 0 or args.rate <= 0 or (args.start and args.start.tzinfo is None):
        parser.error("Use a nonnegative count, positive rate, and timezone-aware start")
    sequence = scenarios(events(args.seed, args.start or datetime.now(timezone.utc)), args.seed, *probabilities)
    with httpx.Client(headers={"X-API-Key":os.getenv("SENTINEL_WRITE_KEY","")},trust_env=False, base_url="http://127.0.0.1:8000") as client:
        sent = 0
        while args.count == 0 or sent < args.count:
            event = next(sequence)
            if args.with_entities:
                suffix = UUID(event["id"]).int
                event.update(merchant=f"M{suffix % 150}", device=f"{event['account']}-D{suffix % 3}")
            if args.jsonl:
                print(json.dumps(event))
            else:
                response = client.post("/transactions", json=event)
                if event["amount_paise"] == 0 and response.status_code != 422:
                    raise RuntimeError("Invalid event did not produce the expected validation response")
                if event["amount_paise"] > 0:
                    response.raise_for_status()
            sent += 1
            if not args.jsonl and sent % args.burst_size == 0:
                time.sleep(args.burst_size / args.rate)

if __name__ == "__main__":
    main()
