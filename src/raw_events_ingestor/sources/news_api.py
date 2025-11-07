"""News API 수집기"""

import time
import httpx
from typing import List, Optional
import logging
from tenacity import retry, stop_after_attempt, wait_exponential

from .base import BaseSource
from ..schemas import RawEvent
from ..config import SourceConfig
from ..metrics import MetricsCollector

logger = logging.getLogger(__name__)


class NewsAPISource(BaseSource):
    """News API 수집기"""
    
    def __init__(self, config: SourceConfig, metrics: Optional[MetricsCollector] = None, 
                 timeout_seconds: int = 30):
        super().__init__("news_api", config)
        self.metrics = metrics
        self.timeout_seconds = timeout_seconds
        self.keywords = config.keywords
        self.api_key = config.api_key
        
        if not self.api_key:
            logger.warning("News API key not provided")
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    def fetch_events(self) -> List[RawEvent]:
        """News API에서 이벤트 가져오기"""
        events = []
        start_time = time.time()
        
        if not self.api_key:
            logger.warning("News API key not available, skipping fetch")
            return events
        
        try:
            with httpx.Client(timeout=self.timeout_seconds) as client:
                for keyword in self.keywords:
                    if not keyword.strip():
                        continue
                    
                    try:
                        # News API 호출
                        params = {
                            'apiKey': self.api_key,
                            'q': keyword.strip(),
                            'language': 'ko',
                            'sortBy': 'publishedAt',
                            'pageSize': 100,
                        }
                        
                        response = client.get(self.config.endpoint, params=params)
                        response.raise_for_status()
                        data = response.json()
                        
                        if data.get('status') != 'ok':
                            logger.warning(f"News API returned status: {data.get('status')}")
                            continue
                        
                        # 기사 처리
                        for article in data.get('articles', []):
                            try:
                                raw_data = {
                                    'title': article.get('title'),
                                    'body': article.get('content'),
                                    'description': article.get('description'),
                                    'url': article.get('url'),
                                    'author': article.get('author') or article.get('source', {}).get('name'),
                                    'published_at': article.get('publishedAt'),
                                    'lang_hint': 'ko',
                                    'tags': [keyword],
                                    'meta': {
                                        'source': article.get('source', {}).get('name'),
                                        'keyword': keyword,
                                    }
                                }
                                
                                event = self.normalize_event(raw_data)
                                if event:
                                    events.append(event)
                            
                            except Exception as e:
                                logger.error(f"Error processing News API article: {e}")
                                continue
                    
                    except httpx.HTTPStatusError as e:
                        logger.error(f"News API HTTP error for keyword {keyword}: {e}")
                        if self.metrics:
                            self.metrics.record_error("news_api", "http_error")
                        continue
                    except Exception as e:
                        logger.error(f"Error fetching News API for keyword {keyword}: {e}")
                        if self.metrics:
                            self.metrics.record_error("news_api", "fetch_error")
                        continue
            
            # 메트릭 기록
            if self.metrics:
                latency_ms = (time.time() - start_time) * 1000
                self.metrics.record_fetch("news_api", latency_ms)
            
            logger.info(f"Fetched {len(events)} events from News API")
            return events
        
        except Exception as e:
            logger.error(f"News API fetch error: {e}")
            if self.metrics:
                self.metrics.record_error("news_api", "unknown_error")
            return []

