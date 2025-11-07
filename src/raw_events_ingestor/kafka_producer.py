"""Kafka 프로듀서 모듈"""

import json
import logging
from typing import List, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from .schemas import RawEvent
from .metrics import MetricsCollector

logger = logging.getLogger(__name__)


class EventProducer:
    """Kafka 이벤트 프로듀서"""
    
    def __init__(self, bootstrap_servers: str, topic_prefix: str = "raw_events", 
                 metrics: Optional[MetricsCollector] = None):
        """
        Args:
            bootstrap_servers: Kafka 브로커 주소
            topic_prefix: 토픽 접두사
            metrics: 메트릭 수집기
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic_prefix = topic_prefix
        self.metrics = metrics
        
        # Kafka 프로듀서 생성
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers.split(','),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',  # 모든 복제본 확인
            retries=3,
            max_in_flight_requests_per_connection=1,  # 순서 보장
            enable_idempotence=True,  # 중복 방지
            request_timeout_ms=30000,
        )
        logger.info(f"Kafka producer initialized: {bootstrap_servers}")
    
    def get_topic_name(self, source: str) -> str:
        """소스별 토픽 이름 생성"""
        return f"{self.topic_prefix}.{source}"
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type(KafkaError)
    )
    def publish(self, event: RawEvent) -> bool:
        """
        이벤트를 Kafka에 publish
        
        Args:
            event: RawEvent 객체
            
        Returns:
            성공 여부
        """
        try:
            topic = self.get_topic_name(event.source)
            event_dict = event.model_dump(mode='json')
            
            # 키는 event_id 사용
            future = self.producer.send(
                topic,
                key=event.event_id,
                value=event_dict
            )
            
            # 동기적으로 결과 확인 (타임아웃 10초)
            record_metadata = future.get(timeout=10)
            
            logger.debug(
                f"Event published: {event.event_id} to {topic} "
                f"[partition={record_metadata.partition}, offset={record_metadata.offset}]"
            )
            
            if self.metrics:
                self.metrics.record_publish(event.source, "success")
            
            return True
            
        except KafkaError as e:
            logger.error(f"Kafka publish error for {event.event_id}: {e}")
            if self.metrics:
                self.metrics.record_publish(event.source, "error")
                self.metrics.record_error(event.source, "kafka_error")
            raise
        
        except Exception as e:
            logger.error(f"Unexpected error publishing {event.event_id}: {e}")
            if self.metrics:
                self.metrics.record_publish(event.source, "error")
                self.metrics.record_error(event.source, "unknown_error")
            raise
    
    def publish_batch(self, events: List[RawEvent]) -> int:
        """
        여러 이벤트를 배치로 publish
        
        Args:
            events: RawEvent 리스트
            
        Returns:
            성공한 이벤트 수
        """
        success_count = 0
        for event in events:
            try:
                if self.publish(event):
                    success_count += 1
            except Exception as e:
                logger.error(f"Failed to publish event {event.event_id}: {e}")
        
        return success_count
    
    def flush(self):
        """프로듀서 버퍼 플러시"""
        self.producer.flush()
    
    def close(self):
        """프로듀서 종료"""
        self.flush()
        self.producer.close()
        logger.info("Kafka producer closed")


