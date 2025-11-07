"""URL 정규화 테스트"""

import pytest
from src.raw_events_ingestor.url_utils import canonicalize_url, extract_domain


class TestCanonicalizeURL:
    """URL 정규화 테스트"""
    
    def test_remove_utm_params(self):
        """UTM 파라미터 제거"""
        url = "https://example.com/article?utm_source=twitter&utm_medium=social&id=123"
        result = canonicalize_url(url)
        assert "utm_source" not in result
        assert "utm_medium" not in result
        assert "id=123" in result
    
    def test_remove_fbclid(self):
        """Facebook 클릭 ID 제거"""
        url = "https://example.com/page?fbclid=abc123&ref=home"
        result = canonicalize_url(url)
        assert "fbclid" not in result
    
    def test_remove_fragment(self):
        """프래그먼트 제거"""
        url = "https://example.com/page#section1"
        result = canonicalize_url(url)
        assert "#" not in result
    
    def test_normalize_domain(self):
        """도메인 소문자 정규화"""
        url = "https://EXAMPLE.COM/Article"
        result = canonicalize_url(url)
        assert "example.com" in result.lower()
    
    def test_preserve_path(self):
        """경로 보존"""
        url = "https://example.com/path/to/article"
        result = canonicalize_url(url)
        assert "/path/to/article" in result
    
    def test_none_input(self):
        """None 입력 처리"""
        assert canonicalize_url(None) is None
    
    def test_empty_string(self):
        """빈 문자열 처리"""
        assert canonicalize_url("") is None
    
    def test_invalid_url(self):
        """잘못된 URL 처리 (원본 반환)"""
        url = "not a valid url"
        result = canonicalize_url(url)
        assert result == url


class TestExtractDomain:
    """도메인 추출 테스트"""
    
    def test_extract_domain(self):
        """도메인 추출"""
        url = "https://example.com/path"
        assert extract_domain(url) == "example.com"
    
    def test_extract_domain_lowercase(self):
        """도메인 소문자 변환"""
        url = "https://EXAMPLE.COM/path"
        assert extract_domain(url) == "example.com"
    
    def test_none_input(self):
        """None 입력 처리"""
        assert extract_domain(None) is None
    
    def test_invalid_url(self):
        """잘못된 URL 처리"""
        assert extract_domain("not a url") is None


