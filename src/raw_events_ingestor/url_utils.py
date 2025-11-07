"""URL 정규화 및 유틸리티"""

from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
from typing import Optional
import re


def canonicalize_url(url: Optional[str]) -> Optional[str]:
    """
    URL을 정규화: UTM 파라미터 제거, 도메인 정규화
    
    Args:
        url: 원본 URL
        
    Returns:
        정규화된 URL 또는 None
    """
    if not url:
        return None
    
    try:
        parsed = urlparse(url)
        
        # 쿼리 파라미터 처리
        query_params = parse_qs(parsed.query, keep_blank_values=True)
        
        # UTM 파라미터 제거
        utm_params = ['utm_source', 'utm_medium', 'utm_campaign', 'utm_term', 'utm_content',
                      'fbclid', 'gclid', 'ref', 'source', 'medium']
        for param in utm_params:
            query_params.pop(param, None)
        
        # 쿼리 재구성
        clean_query = urlencode(query_params, doseq=True)
        
        # 프래그먼트 제거
        clean_fragment = ""
        
        # 정규화된 URL 구성
        canonical = urlunparse((
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path,
            parsed.params,
            clean_query,
            clean_fragment
        ))
        
        # 끝의 슬래시 제거 (선택적)
        if canonical.endswith('/') and len(canonical) > 1:
            canonical = canonical.rstrip('/')
        
        return canonical
    except Exception as e:
        # 파싱 실패 시 원본 반환
        return url


def extract_domain(url: Optional[str]) -> Optional[str]:
    """URL에서 도메인 추출"""
    if not url:
        return None
    try:
        parsed = urlparse(url)
        netloc = parsed.netloc.lower()
        return netloc or None
    except Exception:
        return None

