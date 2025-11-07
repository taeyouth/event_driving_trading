"""SNS 키워드 스트림 수집기"""

import time
from typing import List, Optional
import logging
from tenacity import retry, stop_after_attempt, wait_exponential

from .base import BaseSource
from ..schemas import RawEvent
from ..config import SourceConfig
from ..metrics import MetricsCollector

logger = logging.getLogger(__name__)


class SNSSource(BaseSource):
    """SNS 키워드 스트림 수집기 (예: Twitter/X, Reddit 등)"""
    
    def __init__(self, config: SourceConfig, metrics: Optional[MetricsCollector] = None):
        super().__init__("sns", config)
        self.metrics = metrics
        self.keywords = config.keywords
        self.endpoint = config.endpoint
        
        # 실제 구현에서는 WebSocket 스트림 또는 API를 사용
        # 여기서는 폴링 방식의 예제만 제공
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    def fetch_events(self) -> List[RawEvent]:
        """SNS에서 키워드 관련 이벤트 가져오기"""
        events = []
        start_time = time.time()
        
        try:
            # 실제 구현 예제
            # 1. WebSocket 스트림인 경우: 이미 연결되어 있고 새로운 메시지만 처리
            # 2. REST API인 경우: 키워드별로 검색
            
            # 여기서는 플레이스홀더 구현
            # 실제로는 Twitter API, Reddit API 등을 사용
            logger.info("SNS source fetch - placeholder implementation")
            
            # 예제: 키워드별로 최근 게시물 조회
            for keyword in self.keywords:
                if not keyword.strip():
                    continue
                
                # 실제 API 호출은 여기에 구현
                # 예: Twitter API v2 search, Reddit API 등
                pass
            
            # 메트릭 기록
            if self.metrics:
                latency_ms = (time.time() - start_time) * 1000
                self.metrics.record_fetch("sns", latency_ms)
            
            logger.info(f"Fetched {len(events)} events from SNS")
            return events
        
        except Exception as e:
            logger.error(f"SNS fetch error: {e}")
            if self.metrics:
                self.metrics.record_error("sns", "unknown_error")
            return []
    
    def start_stream(self):
        """WebSocket 스트림 시작 (선택적)"""
        # WebSocket 연결 구현
        pass
    
    def stop_stream(self):
        """WebSocket 스트림 종료"""
        pass


