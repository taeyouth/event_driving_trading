"""설정 관리 모듈"""

import os
from typing import Dict, List, Optional
from pydantic_settings import BaseSettings
from pydantic import BaseModel as PydanticBaseModel
from functools import lru_cache


class SourceConfig(PydanticBaseModel):
    """소스별 설정"""
    endpoint: str
    api_key: Optional[str] = None
    polling_interval_seconds: int = 60
    keywords: List[str] = []
    enabled: bool = True
    rate_limit_per_minute: Optional[int] = None


class IngestorSettings(BaseSettings):
    """인제스터 전역 설정"""
    
    # Kafka 설정
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic_prefix: str = "raw_events"
    
    # 소스별 설정 (환경변수에서 읽거나 기본값 사용)
    # RSS
    rss_feeds: str = ""  # comma-separated URLs
    rss_polling_interval: int = 300  # seconds
    
    # News API
    news_api_key: Optional[str] = None
    news_api_endpoint: str = "https://newsapi.org/v2/everything"
    news_keywords: str = ""  # comma-separated
    news_polling_interval: int = 600
    
    # DART
    dart_api_key: Optional[str] = None
    dart_endpoint: str = "https://opendart.fss.or.kr/api"
    dart_polling_interval: int = 300
    
    # SNS
    sns_stream_endpoint: Optional[str] = None
    sns_keywords: str = ""  # comma-separated
    sns_polling_interval: int = 60
    
    # Schedule
    schedule_endpoint: Optional[str] = None
    schedule_polling_interval: int = 3600
    
    # 중복 필터
    dedup_cache_ttl_seconds: int = 600  # 10분
    
    # 재시도 설정
    max_retries: int = 3
    retry_backoff_factor: float = 2.0
    
    # 타임아웃
    http_timeout_seconds: int = 30
    
    # 메트릭
    enable_metrics: bool = True
    metrics_port: int = 9090
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False

    def get_source_config(self, source: str) -> SourceConfig:
        """소스별 설정 반환"""
        configs = {
            "rss": SourceConfig(
                endpoint="",
                polling_interval_seconds=self.rss_polling_interval,
                keywords=self.rss_feeds.split(",") if self.rss_feeds else []
            ),
            "news_api": SourceConfig(
                endpoint=self.news_api_endpoint,
                api_key=self.news_api_key,
                polling_interval_seconds=self.news_polling_interval,
                keywords=self.news_keywords.split(",") if self.news_keywords else []
            ),
            "dart": SourceConfig(
                endpoint=self.dart_endpoint,
                api_key=self.dart_api_key,
                polling_interval_seconds=self.dart_polling_interval
            ),
            "sns": SourceConfig(
                endpoint=self.sns_stream_endpoint or "",
                polling_interval_seconds=self.sns_polling_interval,
                keywords=self.sns_keywords.split(",") if self.sns_keywords else []
            ),
            "schedule": SourceConfig(
                endpoint=self.schedule_endpoint or "",
                polling_interval_seconds=self.schedule_polling_interval
            )
        }
        return configs.get(source, SourceConfig(endpoint="", polling_interval_seconds=60))


@lru_cache()
def get_settings() -> IngestorSettings:
    """설정 싱글톤"""
    return IngestorSettings()

