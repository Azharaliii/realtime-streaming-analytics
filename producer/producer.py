import argparse
import json
import logging
import random
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

ITEMS = ["phone", "app", "laptop", "delivery service", "support team",
         "website", "camera", "new update"]

TEMPLATES = [
    "I love the {x}!", "The {x} is terrible.", "The {x} is really good.",
    "I am disappointed with the {x}.", "What an amazing experience with the {x}!",
    "The {x} is okay, nothing special.", "I hate how slow the {x} is.",
    "I am using the {x} today.", "The {x} was not bad at all.",
    "Great, the {x} crashed again.", "I just ordered the {x}.",
    "Best {x} I have ever tried!", "Worst experience with the {x}.",
]


def make_post(i):
    return {
        "id": i,
        "post_id": str(uuid.uuid4()),
        "user": f"user_{random.randint(1, 5000)}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "text": random.choice(TEMPLATES).format(x=random.choice(ITEMS)),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=100)
    count = parser.parse_args().count

    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        batch_size=65536,
        linger_ms=10,
        compression_type="gzip",
    )
    failed = []

    def on_error(error):
        failed.append(error)
        log.error("Send failed: %s", error)

    try:
        for i in range(1, count + 1):
            producer.send("social-posts", value=make_post(i)).add_errback(on_error)
            if i % 10000 == 0:
                log.info("Queued %d posts", i)
        producer.flush()
    finally:
        producer.close()

    log.info("Sent %d of %d posts", count - len(failed), count)


if __name__ == "__main__":
    main()