"""중복 이벤트 필터"""

import hashlib
import time
from typing import Optional, Tuple, Dict
from collections import OrderedDict
import logging

logger = logging.getLogger(__name__)


class Deduplicator:
    """
    이벤트 중복 필터
    (url, title, event_time) 키를 사용하여 메모리 캐시로 중복 제거
    """
    
    def __init__(self, ttl_seconds: int = 600):
        """
        Args:
            ttl_seconds: 캐시 TTL (초), 기본 10분
        """
        self.ttl_seconds = ttl_seconds
        # OrderedDict로 LRU 캐시 구현
        self._cache: OrderedDict[str, float] = OrderedDict()
        self._hits = 0
        self._misses = 0
    
    def _make_key(self, url: Optional[str], title: Optional[str], event_time: int) -> str:
        """중복 확인용 키 생성"""
        # None 값을 빈 문자열로 변환
        url_str = (url or "").lower().strip()
        title_str = (title or "").lower().strip()
        
        # 키 조합
        key_data = f"{url_str}|{title_str}|{event_time}"
        return hashlib.sha256(key_data.encode('utf-8')).hexdigest()
    
    def is_duplicate(self, url: Optional[str], title: Optional[str], event_time: int) -> bool:
        """
        이벤트가 중복인지 확인
        
        Args:
            url: 이벤트 URL
            title: 이벤트 제목
            event_time: 이벤트 시각 (epoch_ms)
            
        Returns:
            중복이면 True, 아니면 False
        """
        # 만료된 항목 제거
        self._evict_expired()
        
        key = self._make_key(url, title, event_time)
        now = time.time()
        
        if key in self._cache:
            # TTL 확인
            cached_time = self._cache[key]
            if now - cached_time < self.ttl_seconds:
                self._hits += 1
                # LRU 업데이트
                self._cache.move_to_end(key)
                return True
            else:
                # 만료되었으므로 제거
                del self._cache[key]
        
        # 새 항목 추가
        self._cache[key] = now
        self._cache.move_to_end(key)
        self._misses += 1
        
        # 메모리 사용량 제한 (최대 100k 항목)
        if len(self._cache) > 100000:
            self._cache.popitem(last=False)
        
        return False
    
    def _evict_expired(self):
        """만료된 항목 제거"""
        now = time.time()
        expired_keys = [
            key for key, cached_time in self._cache.items()
            if now - cached_time >= self.ttl_seconds
        ]
        for key in expired_keys:
            del self._cache[key]
    
    def get_stats(self) -> Dict[str, float]:
        """통계 반환"""
        total = self._hits + self._misses
        hit_rate = (self._hits / total * 100) if total > 0 else 0.0
        return {
            "cache_size": len(self._cache),
            "hits": self._hits,
            "misses": self._misses,
            "hit_rate": hit_rate
        }
    
    def clear(self):
        """캐시 초기화"""
        self._cache.clear()
        self._hits = 0
        self._misses = 0


