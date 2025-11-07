"""RSS 피드 수집기"""

import time
import feedparser
from typing import List, Optional
import logging
from tenacity import retry, stop_after_attempt, wait_exponential

from .base import BaseSource
from ..schemas import RawEvent
from ..config import SourceConfig
from ..metrics import MetricsCollector

logger = logging.getLogger(__name__)


class RSSSource(BaseSource):
    """RSS 피드 수집기"""
    
    def __init__(self, config: SourceConfig, metrics: Optional[MetricsCollector] = None):
        super().__init__("rss", config)
        self.metrics = metrics
        self.feeds = [url.strip() for url in config.keywords if url.strip()]
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    def fetch_events(self) -> List[RawEvent]:
        """RSS 피드에서 이벤트 가져오기"""
        events = []
        start_time = time.time()
        
        try:
            for feed_url in self.feeds:
                try:
                    feed = feedparser.parse(feed_url)
                    
                    if feed.bozo:
                        logger.warning(f"Feed parsing error for {feed_url}: {feed.bozo_exception}")
                    
                    for entry in feed.entries:
                        try:
                            # 파싱된 데이터 구성
                            title = getattr(entry, 'title', None)
                            link = getattr(entry, 'link', None)
                            author = getattr(entry, 'author', None)
                            published = getattr(entry, 'published', None)
                            summary = getattr(entry, 'summary', None)
                            description = getattr(entry, 'description', None)
                            content_list = getattr(entry, 'content', None)
                            body = None
                            if isinstance(content_list, list) and content_list:
                                body = content_list[0].get('value') if isinstance(content_list[0], dict) else None
                            tags_attr = getattr(entry, 'tags', []) or []
                            tags = [getattr(tag, 'term', None) for tag in tags_attr if getattr(tag, 'term', None)]

                            raw_data = {
                                'title': title,
                                'body': body,
                                'summary': summary,
                                'description': description,
                                'url': link,
                                'author': author,
                                'published_at': published,
                                'tags': tags,
                                'meta': {
                                    'feed_url': feed_url,
                                    'feed_title': getattr(feed.feed, 'title', None),
                                }
                            }
                            
                            event = self.normalize_event(raw_data)
                            if event:
                                events.append(event)
                        
                        except Exception as e:
                            logger.error(f"Error processing RSS entry from {feed_url}: {e}")
                            continue
                
                except Exception as e:
                    logger.error(f"Error fetching RSS feed {feed_url}: {e}")
                    if self.metrics:
                        self.metrics.record_error("rss", "fetch_error")
                    continue
            
            # 메트릭 기록
            if self.metrics:
                latency_ms = (time.time() - start_time) * 1000
                self.metrics.record_fetch("rss", latency_ms)
            
            logger.info(f"Fetched {len(events)} events from RSS feeds")
            return events
        
        except Exception as e:
            logger.error(f"RSS fetch error: {e}")
            if self.metrics:
                self.metrics.record_error("rss", "unknown_error")
            return []

