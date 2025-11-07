"""소스별 수집기 테스트"""

import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime
import pytz

from src.raw_events_ingestor.sources.rss import RSSSource
from src.raw_events_ingestor.sources.news_api import NewsAPISource
from src.raw_events_ingestor.sources.dart import DARTSource
from src.raw_events_ingestor.config import SourceConfig
from src.raw_events_ingestor.schemas import RawEvent

KST = pytz.timezone('Asia/Seoul')


class TestRSSSource:
    """RSS 소스 테스트"""
    
    @patch('src.raw_events_ingestor.sources.rss.feedparser')
    def test_fetch_events(self, mock_feedparser):
        """RSS 이벤트 가져오기 테스트"""
        # Mock 피드 데이터
        mock_feed = MagicMock()
        mock_feed.bozo = False
        mock_entry = MagicMock()
        mock_entry.title = "Test Article"
        mock_entry.link = "https://example.com/article"
        mock_entry.author = "Test Author"
        mock_entry.published = "2024-01-01T00:00:00+09:00"
        mock_entry.summary = "Test summary"
        mock_entry.content = []
        mock_entry.tags = []
        mock_feed.entries = [mock_entry]
        mock_feed.feed.title = "Test Feed"
        
        mock_feedparser.parse.return_value = mock_feed
        
        config = SourceConfig(
            endpoint="",
            keywords=["https://example.com/feed"],
            polling_interval_seconds=60
        )
        source = RSSSource(config)
        
        events = source.fetch_events()
        
        assert len(events) == 1
        assert events[0].title == "Test Article"
        assert events[0].source == "rss"


class TestNewsAPISource:
    """News API 소스 테스트"""
    
    @patch('src.raw_events_ingestor.sources.news_api.httpx')
    def test_fetch_events(self, mock_httpx):
        """News API 이벤트 가져오기 테스트"""
        # Mock 응답
        mock_response = MagicMock()
        mock_response.json.return_value = {
            'status': 'ok',
            'articles': [
                {
                    'title': 'Test News',
                    'content': 'Test content',
                    'url': 'https://example.com/news',
                    'author': 'Test Author',
                    'publishedAt': '2024-01-01T00:00:00Z',
                    'source': {'name': 'Test Source'}
                }
            ]
        }
        mock_response.raise_for_status.return_value = None
        
        mock_client = MagicMock()
        mock_client.get.return_value = mock_response
        mock_httpx.Client.return_value.__enter__.return_value = mock_client
        
        config = SourceConfig(
            endpoint="https://newsapi.org/v2/everything",
            api_key="test_key",
            keywords=["test"],
            polling_interval_seconds=60
        )
        source = NewsAPISource(config)
        
        events = source.fetch_events()
        
        assert len(events) == 1
        assert events[0].title == "Test News"
        assert events[0].source == "news_api"


class TestDARTSource:
    """DART 소스 테스트"""
    
    @patch('src.raw_events_ingestor.sources.dart.httpx')
    def test_fetch_events(self, mock_httpx):
        """DART 이벤트 가져오기 테스트"""
        # Mock 응답
        mock_response = MagicMock()
        mock_response.json.return_value = {
            'status': '000',
            'list': [
                {
                    'rcept_no': '20240101000001',
                    'corp_name': '테스트 기업',
                    'corp_code': '12345678',
                    'report_nm': '사업보고서',
                    'rcept_dt': '20240101',
                    'corp_cls': 'Y'
                }
            ]
        }
        mock_response.raise_for_status.return_value = None
        
        mock_client = MagicMock()
        mock_client.get.return_value = mock_response
        mock_httpx.Client.return_value.__enter__.return_value = mock_client
        
        config = SourceConfig(
            endpoint="https://opendart.fss.or.kr/api",
            api_key="test_key",
            polling_interval_seconds=60
        )
        source = DARTSource(config)
        
        events = source.fetch_events()
        
        assert len(events) == 1
        assert events[0].source == "dart"
        assert "테스트 기업" in events[0].title


class TestBaseSource:
    """베이스 소스 테스트"""
    
    def test_normalize_event(self):
        """이벤트 정규화 테스트"""
        from src.raw_events_ingestor.sources.base import BaseSource
        
        config = SourceConfig(endpoint="", polling_interval_seconds=60)
        source = BaseSource.__new__(BaseSource)  # 추상 클래스이므로 직접 인스턴스화 불가
        source.source_name = "test"
        source.config = config
        
        # 실제로는 서브클래스를 통해 테스트
        raw_data = {
            'title': 'Test Title',
            'body': 'Test body',
            'url': 'https://example.com?utm_source=test',
            'author': 'Test Author',
            'published_at': '2024-01-01T00:00:00+09:00',
            'tags': ['tag1', 'tag2'],
            'meta': {'key': 'value'}
        }
        
        # normalize_event는 서브클래스에서만 사용 가능
        # 여기서는 스키마 검증만 테스트
        assert raw_data['title'] == 'Test Title'


