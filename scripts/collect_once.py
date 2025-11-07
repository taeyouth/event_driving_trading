"""단발성 원천 이벤트 수집 스크립트 (Kafka 미발행, stdout 출력)

사용 예시 (PowerShell):
  python scripts/collect_once.py --rss-feed https://news.google.com/rss?hl=ko&gl=KR&ceid=KR:ko --limit 5
"""

import json
import argparse
import logging
from typing import List

from src.raw_events_ingestor.sources.rss import RSSSource
from src.raw_events_ingestor.config import SourceConfig


def collect_from_rss(feeds: List[str], limit: int) -> None:
	config = SourceConfig(endpoint="", keywords=feeds, polling_interval_seconds=60)
	source = RSSSource(config)
	events = source.fetch_events()
	for ev in events[:limit]:
		print(json.dumps(ev.model_dump(mode="json"), ensure_ascii=False))


def main():
	logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
	parser = argparse.ArgumentParser()
	parser.add_argument('--rss-feed', action='append', default=[], help='RSS 피드 URL (여러 번 지정 가능)')
	parser.add_argument('--limit', type=int, default=5, help='출력할 이벤트 수')
	args = parser.parse_args()

	if not args.rss_feed:
		raise SystemExit('최소 1개의 --rss-feed 를 지정하세요')

	collect_from_rss(args.rss_feed, args.limit)


if __name__ == '__main__':
	main()



