"""Kafka raw_events.* 콘솔 소비 스크립트

예시 (PowerShell):
  python scripts/consume.py --topic raw_events.rss --bootstrap localhost:9092 --from-beginning
"""

import argparse
import json
import sys
from kafka import KafkaConsumer


def main():
	parser = argparse.ArgumentParser(description="Kafka 토픽 콘솔 소비자")
	parser.add_argument("--topic", required=True, help="소비할 토픽명 (예: raw_events.rss)")
	parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap-servers")
	parser.add_argument("--from-beginning", action="store_true", help="초기 오프셋부터 읽기")
	parser.add_argument("--group", default="console-consumer", help="Consumer group id")
	parser.add_argument("--pretty", action="store_true", help="JSON pretty print")
	args = parser.parse_args()

	auto_offset_reset = "earliest" if args.from_beginning else "latest"

	consumer = KafkaConsumer(
		args.topic,
		bootstrap_servers=[args.bootstrap],
		auto_offset_reset=auto_offset_reset,
		enable_auto_commit=True,
		group_id=args.group,
		value_deserializer=lambda v: json.loads(v.decode("utf-8")),
	)

	print(f"[start] consuming topic={args.topic} bootstrap={args.bootstrap} from={auto_offset_reset}")
	for msg in consumer:
		value = msg.value
		if args.pretty:
			print(json.dumps(value, ensure_ascii=False, indent=2))
		else:
			print(json.dumps(value, ensure_ascii=False))
		sys.stdout.flush()


if __name__ == "__main__":
	main()



