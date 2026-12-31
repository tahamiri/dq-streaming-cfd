"""Push stream.jsonl to our own uniquely-prefixed Kafka topic."""
import json
import sys
import time

from kafka import KafkaProducer

TOPIC = "tahamiri-dq-streaming-cfd"


def main():
    infile = sys.argv[1] if len(sys.argv) > 1 else "stream.jsonl"
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        api_version=(3, 7, 0),
    )
    n = 0
    t0 = time.time()
    with open(infile) as f:
        for line in f:
            rec = json.loads(line)
            producer.send(TOPIC, rec)
            n += 1
            if n % 10000 == 0:
                print(f"  sent {n}...")
    producer.flush()
    print(f"Produced {n} records to topic '{TOPIC}' in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
