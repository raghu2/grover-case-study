import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta

import boto3
from botocore.exceptions import BotoCoreError, ClientError

BUCKET = "events"
DAYS = 3
FILES_PER_DAY = 200
MIN_BYTES, MAX_BYTES = 2048, 16384
EXTENSIONS = ["json", "evt", "dat", "log"]
EVENT_TYPES = ["page_view", "add_to_cart", "checkout", "rental_started", "rental_extended", "return_requested"]
DEVICES = ["ios", "android", "web"]
CURRENCY_BY_COUNTRY = {"DE": "EUR", "NL": "EUR", "AT": "EUR", "ES": "EUR", "US": "USD"}
# name, category, monthly rental price
PRODUCTS = [
    ("MacBook Air M2", "laptops", 39.90),
    ("Dell XPS 13", "laptops", 34.50),
    ("iPad Air", "tablets", 19.90),
    ("Samsung Galaxy Tab S9", "tablets", 21.00),
    ("iPhone 15", "phones", 36.90),
    ("Google Pixel 8", "phones", 27.50),
    ("Sony WH-1000XM5", "audio", 12.90),
    ("AirPods Pro", "audio", 8.90),
    ("PlayStation 5", "gaming", 29.90),
    ("Nintendo Switch OLED", "gaming", 14.90),
    ("GoPro Hero 12", "cameras", 17.90),
    ("Canon EOS R50", "cameras", 31.00),
    ("Dyson V15 Detect", "home", 24.90),
    ("Philips Hue Starter Kit", "home", 6.90),
    ("Garmin Fenix 7", "wearables", 22.90),
]

s3 = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://s3:9000"))


def make_event(day):
    name, category, price = random.choice(PRODUCTS)
    country = random.choice(list(CURRENCY_BY_COUNTRY))
    ts = day.replace(hour=random.randint(7, 23), minute=random.randint(0, 59), second=random.randint(0, 59))
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(EVENT_TYPES),
        "user_id": f"usr_{random.randint(10000, 99999)}",
        "product_name": name,
        "category": category,
        "amount": price,
        "currency": CURRENCY_BY_COUNTRY[country],
        "country": country,
        "device": random.choice(DEVICES),
        "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%S"),
    }


def make_file(day):
    # aim a bit below the max so the last event can't push the file over the size limit
    target = random.randint(MIN_BYTES + 500, MAX_BYTES - 500)
    events = []
    while len(json.dumps({"events": events})) < target:
        events.append(make_event(day))
    return json.dumps({"events": events})


def make_key(day):
    return f"raw/{day:%Y-%m-%d}/{uuid.uuid4().hex[: random.randint(8, 16)]}.{random.choice(EXTENSIONS)}"


def wait_for_s3():
    for _ in range(30):
        try:
            s3.head_bucket(Bucket=BUCKET)
            return
        except (BotoCoreError, ClientError):
            time.sleep(2)
    raise SystemExit("Could not reach S3 after 60 seconds, giving up")


def main():
    wait_for_s3()
    today = datetime.now()
    first_body = None
    for offset in range(DAYS, 0, -1):
        day = today - timedelta(days=offset)
        for i in range(FILES_PER_DAY):
            body = make_file(day)
            first_body = first_body or body
            # the very last file is cut short, like an upload that got interrupted
            if offset == 1 and i == FILES_PER_DAY - 1:
                body = body[:-50]
            s3.put_object(Bucket=BUCKET, Key=make_key(day), Body=body.encode())
    # upload the first file again under a new name, so the same events show up twice
    s3.put_object(Bucket=BUCKET, Key=make_key(today - timedelta(days=1)), Body=first_body.encode())
    print(f"Uploaded {DAYS * FILES_PER_DAY + 1} files to s3://{BUCKET}/raw/")


if __name__ == "__main__":
    main()
