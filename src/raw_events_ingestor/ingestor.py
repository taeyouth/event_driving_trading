"""메인 인제스터 오케스트레이터"""

import time
import signal
import logging
import threading
from typing import Dict

from .config import get_settings
from .kafka_producer import EventProducer
from .deduplicator import Deduplicator
from .metrics import MetricsCollector
from .sources import RSSSource, NewsAPISource, DARTSource, SNSSource, ScheduleSource
from .schemas import RawEvent

logger = logging.getLogger(__name__)


class RawEventsIngestor:
    """Raw 이벤트 인제스터 메인 클래스"""
    
    def __init__(self):
        """인제스터 초기화"""
        self.settings = get_settings()
        self.running = False
        self.executor = None
        
        # Kafka 프로듀서
        self.producer = EventProducer(
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            topic_prefix=self.settings.kafka_topic_prefix,
            metrics=None  # 나중에 설정
        )
        
        # 중복 필터
        self.deduplicator = Deduplicator(
            ttl_seconds=self.settings.dedup_cache_ttl_seconds
        )
        
        # 메트릭 수집기
        self.metrics = MetricsCollector(
            enabled=self.settings.enable_metrics,
            port=self.settings.metrics_port
        )
        self.producer.metrics = self.metrics
        
        # 소스 수집기 초기화
        self.sources: Dict[str, any] = {}
        self._init_sources()
        
        # 신호 핸들러 등록
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _init_sources(self):
        """소스별 수집기 초기화"""
        # RSS
        rss_config = self.settings.get_source_config("rss")
        if rss_config.enabled and rss_config.keywords:
            self.sources["rss"] = RSSSource(rss_config, self.metrics)
        
        # News API
        news_config = self.settings.get_source_config("news_api")
        if news_config.enabled and news_config.api_key:
            self.sources["news_api"] = NewsAPISource(
                news_config, 
                self.metrics,
                timeout_seconds=self.settings.http_timeout_seconds
            )
        
        # DART
        dart_config = self.settings.get_source_config("dart")
        if dart_config.enabled and dart_config.api_key:
            self.sources["dart"] = DARTSource(
                dart_config,
                self.metrics,
                timeout_seconds=self.settings.http_timeout_seconds
            )
        
        # SNS
        sns_config = self.settings.get_source_config("sns")
        if sns_config.enabled:
            self.sources["sns"] = SNSSource(sns_config, self.metrics)
        
        # Schedule
        schedule_config = self.settings.get_source_config("schedule")
        if schedule_config.enabled:
            self.sources["schedule"] = ScheduleSource(schedule_config, self.metrics)
        
        logger.info(f"Initialized {len(self.sources)} sources: {list(self.sources.keys())}")
    
    def _process_events(self, events: List[RawEvent], source_name: str) -> int:
        """
        이벤트를 중복 필터링하고 Kafka에 publish
        
        Args:
            events: 처리할 이벤트 리스트
            source_name: 소스 이름
            
        Returns:
            publish된 이벤트 수
        """
        published = 0
        
        for event in events:
            # 중복 체크
            if self.deduplicator.is_duplicate(event.url, event.title, event.event_time):
                if self.metrics:
                    self.metrics.record_dedup_hit(source_name)
                logger.debug(f"Duplicate event skipped: {event.event_id}")
                continue
            
            # Kafka publish
            try:
                if self.producer.publish(event):
                    published += 1
            except Exception as e:
                logger.error(f"Failed to publish event {event.event_id}: {e}")
        
        return published
    
    def _fetch_and_publish(self, source_name: str, source) -> int:
        """
        소스에서 이벤트를 가져와서 publish
        
        Args:
            source_name: 소스 이름
            source: 소스 객체
            
        Returns:
            publish된 이벤트 수
        """
        if not source.should_fetch():
            return 0
        
        try:
            # 이벤트 fetch
            events = source.fetch_events()
            source.mark_fetched()
            
            if not events:
                return 0
            
            # 처리 및 publish
            published = self._process_events(events, source_name)
            
            logger.info(
                f"Source {source_name}: fetched={len(events)}, published={published}"
            )
            
            return published
        
        except Exception as e:
            logger.error(f"Error in source {source_name}: {e}", exc_info=True)
            if self.metrics:
                self.metrics.record_error(source_name, "fetch_error")
            return 0
    
    def _run_source_loop(self, source_name: str, source):
        """소스별 폴링 루프"""
        logger.info(f"Starting source loop for {source_name}")
        
        while self.running:
            try:
                self._fetch_and_publish(source_name, source)
                
                # 다음 fetch까지 대기
                sleep_time = source.config.polling_interval_seconds
                for _ in range(sleep_time):
                    if not self.running:
                        break
                    time.sleep(1)
            
            except Exception as e:
                logger.error(f"Error in source loop {source_name}: {e}", exc_info=True)
                time.sleep(5)  # 에러 시 짧은 대기 후 재시도
        
        logger.info(f"Source loop for {source_name} stopped")
    
    def start(self):
        """인제스터 시작"""
        if self.running:
            logger.warning("Ingestor is already running")
            return
        
        self.running = True
        logger.info("Starting Raw Events Ingestor...")
        
        # 메트릭 서버 시작
        self.metrics.start()
        
        # 각 소스별로 별도 스레드에서 실행
        threads = []
        for source_name, source in self.sources.items():
            thread = threading.Thread(
                target=self._run_source_loop,
                args=(source_name, source),
                daemon=True,
                name=f"source-{source_name}"
            )
            thread.start()
            threads.append(thread)
            logger.info(f"Started thread for source: {source_name}")
        
        # 메인 루프: 메트릭 업데이트 및 헬스체크
        try:
            while self.running:
                time.sleep(60)  # 1분마다 메트릭 업데이트
                
                # 중복 필터 캐시 크기 업데이트
                stats = self.deduplicator.get_stats()
                if self.metrics:
                    self.metrics.update_cache_size(stats['cache_size'])
                
                logger.debug(f"Cache stats: {stats}")
        
        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
        finally:
            self.stop()
    
    def stop(self):
        """인제스터 종료"""
        if not self.running:
            return
        
        logger.info("Stopping Raw Events Ingestor...")
        self.running = False
        
        # Kafka 프로듀서 종료
        self.producer.close()
        
        logger.info("Raw Events Ingestor stopped")
    
    def _signal_handler(self, signum, frame):
        """신호 핸들러"""
        logger.info(f"Received signal {signum}")
        self.stop()


def main():
    """메인 진입점"""
    # 로깅 설정
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # 인제스터 시작
    ingestor = RawEventsIngestor()
    ingestor.start()


if __name__ == "__main__":
    main()

