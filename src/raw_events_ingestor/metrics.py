"""메트릭 수집 모듈"""

import time
from typing import Optional
from prometheus_client import Counter, Histogram, Gauge, start_http_server
import logging

logger = logging.getLogger(__name__)

# 메트릭 정의
fetch_latency_ms = Histogram(
    'ingestor_fetch_latency_ms',
    '소스별 fetch 지연시간 (ms)',
    ['source']
)

publish_qps = Counter(
    'ingestor_publish_total',
    'Kafka publish된 이벤트 수',
    ['source', 'status']
)

dedup_hit_rate = Counter(
    'ingestor_dedup_hits_total',
    '중복 필터 히트 수',
    ['source']
)

error_rate = Counter(
    'ingestor_errors_total',
    '에러 발생 수',
    ['source', 'error_type']
)

cache_size = Gauge(
    'ingestor_cache_size',
    '중복 필터 캐시 크기'
)

events_in_flight = Gauge(
    'ingestor_events_in_flight',
    '처리 중인 이벤트 수'
)


class MetricsCollector:
    """메트릭 수집 래퍼"""
    
    def __init__(self, enabled: bool = True, port: int = 9090):
        self.enabled = enabled
        self.port = port
        self._started = False
    
    def start(self):
        """메트릭 서버 시작"""
        if self.enabled and not self._started:
            try:
                start_http_server(self.port)
                self._started = True
                logger.info(f"Metrics server started on port {self.port}")
            except Exception as e:
                logger.warning(f"Failed to start metrics server: {e}")
    
    def record_fetch(self, source: str, latency_ms: float):
        """fetch 지연시간 기록"""
        if self.enabled:
            fetch_latency_ms.labels(source=source).observe(latency_ms)
    
    def record_publish(self, source: str, status: str = "success"):
        """publish 성공/실패 기록"""
        if self.enabled:
            publish_qps.labels(source=source, status=status).inc()
    
    def record_dedup_hit(self, source: str):
        """중복 필터 히트 기록"""
        if self.enabled:
            dedup_hit_rate.labels(source=source).inc()
    
    def record_error(self, source: str, error_type: str):
        """에러 기록"""
        if self.enabled:
            error_rate.labels(source=source, error_type=error_type).inc()
    
    def update_cache_size(self, size: int):
        """캐시 크기 업데이트"""
        if self.enabled:
            cache_size.set(size)
    
    def update_events_in_flight(self, count: int):
        """처리 중인 이벤트 수 업데이트"""
        if self.enabled:
            events_in_flight.set(count)


