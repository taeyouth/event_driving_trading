"""소스 베이스 클래스"""

import time
from abc import ABC, abstractmethod
from typing import List, Optional
from datetime import datetime
import pytz
import logging

from ..schemas import RawEvent
from ..config import SourceConfig
from ..url_utils import canonicalize_url

logger = logging.getLogger(__name__)

# KST 타임존
KST = pytz.timezone('Asia/Seoul')


def get_kst_now_ms() -> int:
    """현재 시각을 KST 기준 epoch_ms로 반환"""
    now = datetime.now(KST)
    return int(now.timestamp() * 1000)


def parse_timestamp(ts_str: Optional[str], default: Optional[int] = None) -> int:
    """
    타임스탬프 문자열을 파싱하여 epoch_ms로 변환
    
    Args:
        ts_str: 타임스탬프 문자열
        default: 파싱 실패 시 사용할 기본값 (없으면 현재 시각)
        
    Returns:
        epoch_ms
    """
    if default is None:
        default = get_kst_now_ms()
    
    if not ts_str:
        return default
    
    try:
        # 여러 형식 지원
        # ISO 8601 형식
        if 'T' in ts_str or '+' in ts_str or 'Z' in ts_str:
            dt = datetime.fromisoformat(ts_str.replace('Z', '+00:00'))
            if dt.tzinfo is None:
                dt = KST.localize(dt)
            return int(dt.timestamp() * 1000)
        
        # Unix timestamp (초)
        try:
            ts_float = float(ts_str)
            if ts_float < 1e12:  # 초 단위
                return int(ts_float * 1000)
            else:  # 밀리초 단위
                return int(ts_float)
        except ValueError:
            pass
        
        return default
    except Exception as e:
        logger.warning(f"Failed to parse timestamp {ts_str}: {e}")
        return default


class BaseSource(ABC):
    """소스 수집기 베이스 클래스"""
    
    def __init__(self, source_name: str, config: SourceConfig):
        """
        Args:
            source_name: 소스 이름 (rss, news_api 등)
            config: 소스별 설정
        """
        self.source_name = source_name
        self.config = config
        self.last_fetch_time: Optional[float] = None
        self.last_cursor: Optional[str] = None  # 오프셋/커서 저장용
    
    def fetch_events(self) -> List[RawEvent]:
        """
        소스에서 이벤트를 가져옴. 서브클래스에서 오버라이드해야 함.
        """
        raise NotImplementedError("fetch_events must be implemented by subclasses")
    
    def normalize_event(self, raw_data: dict) -> Optional[RawEvent]:
        """
        소스별 raw 데이터를 RawEvent로 변환
        
        Args:
            raw_data: 소스별 원시 데이터
            
        Returns:
            RawEvent 또는 None
        """
        collected_at = get_kst_now_ms()
        
        # event_time 추출 (없으면 collected_at 사용)
        event_time = parse_timestamp(
            raw_data.get('event_time') or raw_data.get('published_at') or raw_data.get('created_at'),
            default=collected_at
        )
        
        # 미래 시각 체크 (현재 시각 + 1시간 이내만 허용)
        if event_time > collected_at + 3600 * 1000:
            logger.warning(f"Future timestamp detected: {event_time} > {collected_at}")
            event_time = collected_at
        
        # URL 정규화
        url = canonicalize_url(raw_data.get('url'))
        
        # 본문 처리 (없으면 요약 사용)
        body = raw_data.get('body') or raw_data.get('content') or raw_data.get('summary') or raw_data.get('description')
        
        # 소셜 메트릭
        social_metrics = None
        if 'social_metrics' in raw_data:
            sm = raw_data['social_metrics']
            social_metrics = {
                'like': sm.get('like', 0) or 0,
                'share': sm.get('share', 0) or 0,
                'comment': sm.get('comment', 0) or 0,
            }
        
        event = RawEvent(
            source=self.source_name,
            collected_at=collected_at,
            event_time=event_time,
            lang_hint=raw_data.get('lang_hint') or raw_data.get('language'),
            title=raw_data.get('title'),
            body=body,
            url=url,
            author=raw_data.get('author'),
            social_metrics=social_metrics,
            tags_raw=raw_data.get('tags', []) or [],
            source_meta=raw_data.get('meta', {}) or {}
        )
        
        return event
    
    def should_fetch(self) -> bool:
        """폴링 주기에 따라 fetch 여부 결정"""
        if self.last_fetch_time is None:
            return True
        
        elapsed = time.time() - self.last_fetch_time
        return elapsed >= self.config.polling_interval_seconds
    
    def mark_fetched(self):
        """fetch 완료 표시"""
        self.last_fetch_time = time.time()
    
    def save_cursor(self, cursor: str):
        """커서 저장 (at-least-once 보장용)"""
        self.last_cursor = cursor
        # 실제로는 파일이나 DB에 저장해야 함
    
    def get_cursor(self) -> Optional[str]:
        """저장된 커서 반환"""
        return self.last_cursor

