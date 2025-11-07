"""스키마 테스트"""

import pytest
from src.raw_events_ingestor.schemas import RawEvent, SocialMetrics


class TestRawEvent:
    """RawEvent 스키마 테스트"""
    
    def test_create_event(self):
        """이벤트 생성"""
        event = RawEvent(
            source="rss",
            collected_at=1000000,
            event_time=1000000,
            title="Test",
            url="https://example.com"
        )
        
        assert event.source == "rss"
        assert event.title == "Test"
        assert event.event_id is not None
    
    def test_invalid_source(self):
        """잘못된 소스 검증"""
        with pytest.raises(ValueError):
            RawEvent(
                source="invalid",
                collected_at=1000000,
                event_time=1000000
            )
    
    def test_social_metrics(self):
        """소셜 메트릭 테스트"""
        metrics = SocialMetrics(like=10, share=5, comment=3)
        event = RawEvent(
            source="sns",
            collected_at=1000000,
            event_time=1000000,
            social_metrics=metrics
        )
        
        assert event.social_metrics.like == 10
        assert event.social_metrics.share == 5
    
    def test_default_values(self):
        """기본값 테스트"""
        event = RawEvent(
            source="rss",
            collected_at=1000000,
            event_time=1000000
        )
        
        assert event.tags_raw == []
        assert event.source_meta == {}
        assert event.lang_hint is None


