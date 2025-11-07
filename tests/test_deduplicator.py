"""중복 필터 테스트"""

import pytest
import time
from src.raw_events_ingestor.deduplicator import Deduplicator


class TestDeduplicator:
    """중복 필터 테스트"""
    
    def test_deduplicate_same_event(self):
        """동일 이벤트 중복 체크"""
        dedup = Deduplicator(ttl_seconds=60)
        
        url = "https://example.com/article"
        title = "Test Article"
        event_time = int(time.time() * 1000)
        
        # 첫 번째: 중복 아님
        assert not dedup.is_duplicate(url, title, event_time)
        
        # 두 번째: 중복
        assert dedup.is_duplicate(url, title, event_time)
    
    def test_different_events(self):
        """다른 이벤트는 중복 아님"""
        dedup = Deduplicator(ttl_seconds=60)
        
        url1 = "https://example.com/article1"
        url2 = "https://example.com/article2"
        title = "Test Article"
        event_time = int(time.time() * 1000)
        
        assert not dedup.is_duplicate(url1, title, event_time)
        assert not dedup.is_duplicate(url2, title, event_time)
    
    def test_different_titles(self):
        """다른 제목은 중복 아님"""
        dedup = Deduplicator(ttl_seconds=60)
        
        url = "https://example.com/article"
        title1 = "Title 1"
        title2 = "Title 2"
        event_time = int(time.time() * 1000)
        
        assert not dedup.is_duplicate(url, title1, event_time)
        assert not dedup.is_duplicate(url, title2, event_time)
    
    def test_case_insensitive(self):
        """대소문자 무시"""
        dedup = Deduplicator(ttl_seconds=60)
        
        url1 = "https://EXAMPLE.com/Article"
        url2 = "https://example.com/article"
        title1 = "TITLE"
        title2 = "title"
        event_time = int(time.time() * 1000)
        
        assert not dedup.is_duplicate(url1, title1, event_time)
        # 대소문자만 다른 경우 중복으로 간주
        assert dedup.is_duplicate(url2, title2, event_time)
    
    def test_ttl_expiration(self):
        """TTL 만료 테스트"""
        dedup = Deduplicator(ttl_seconds=1)  # 1초 TTL
        
        url = "https://example.com/article"
        title = "Test"
        event_time = int(time.time() * 1000)
        
        assert not dedup.is_duplicate(url, title, event_time)
        assert dedup.is_duplicate(url, title, event_time)
        
        # 1초 후 만료
        time.sleep(1.1)
        assert not dedup.is_duplicate(url, title, event_time)
    
    def test_stats(self):
        """통계 테스트"""
        dedup = Deduplicator(ttl_seconds=60)
        
        url = "https://example.com/article"
        title = "Test"
        event_time = int(time.time() * 1000)
        
        dedup.is_duplicate(url, title, event_time)  # miss
        dedup.is_duplicate(url, title, event_time)  # hit
        
        stats = dedup.get_stats()
        assert stats['hits'] == 1
        assert stats['misses'] == 1
        assert stats['hit_rate'] == 50.0
        assert stats['cache_size'] == 1
    
    def test_none_values(self):
        """None 값 처리"""
        dedup = Deduplicator(ttl_seconds=60)
        
        # None 값도 처리 가능
        assert not dedup.is_duplicate(None, None, int(time.time() * 1000))
        assert dedup.is_duplicate(None, None, int(time.time() * 1000))


