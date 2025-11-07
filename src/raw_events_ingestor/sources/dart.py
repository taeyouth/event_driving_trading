"""DART (전자공시) 수집기"""

import time
import httpx
from typing import List, Optional
from datetime import datetime, timedelta
import logging
from tenacity import retry, stop_after_attempt, wait_exponential

from .base import BaseSource
from ..schemas import RawEvent
from ..config import SourceConfig
from ..metrics import MetricsCollector

logger = logging.getLogger(__name__)


class DARTSource(BaseSource):
    """DART 전자공시 수집기"""
    
    def __init__(self, config: SourceConfig, metrics: Optional[MetricsCollector] = None,
                 timeout_seconds: int = 30):
        super().__init__("dart", config)
        self.metrics = metrics
        self.timeout_seconds = timeout_seconds
        self.api_key = config.api_key
        
        if not self.api_key:
            logger.warning("DART API key not provided")
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    def fetch_events(self) -> List[RawEvent]:
        """DART에서 공시 이벤트 가져오기"""
        events = []
        start_time = time.time()
        
        if not self.api_key:
            logger.warning("DART API key not available, skipping fetch")
            return events
        
        try:
            # 최근 1일치 공시 조회
            today = datetime.now()
            bgn_de = (today - timedelta(days=1)).strftime('%Y%m%d')
            end_de = today.strftime('%Y%m%d')
            
            with httpx.Client(timeout=self.timeout_seconds) as client:
                # 공시 목록 조회 API
                list_params = {
                    'crtfc_key': self.api_key,
                    'bgn_de': bgn_de,
                    'end_de': end_de,
                    'page_no': '1',
                    'page_count': '100',
                }
                
                list_url = f"{self.config.endpoint}/list.json"
                response = client.get(list_url, params=list_params)
                response.raise_for_status()
                data = response.json()
                
                if data.get('status') != '000':
                    logger.warning(f"DART API returned status: {data.get('status')}")
                    if self.metrics:
                        self.metrics.record_error("dart", "api_error")
                    return events
                
                # 공시 항목 처리
                for item in data.get('list', []):
                    try:
                        # 공시 상세 URL 구성
                        rcept_no = item.get('rcept_no')
                        detail_url = f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept_no}"
                        
                        raw_data = {
                            'title': f"[{item.get('corp_name', '')}] {item.get('report_nm', '')}",
                            'body': f"공시제목: {item.get('report_nm', '')}\n기업명: {item.get('corp_name', '')}\n공시일: {item.get('rcept_dt', '')}",
                            'url': detail_url,
                            'author': item.get('corp_name'),
                            'published_at': self._parse_dart_date(item.get('rcept_dt')),
                            'lang_hint': 'ko',
                            'tags': [item.get('corp_cls', ''), item.get('report_nm', '')],
                            'meta': {
                                'corp_code': item.get('corp_code'),
                                'corp_name': item.get('corp_name'),
                                'rcept_no': rcept_no,
                                'rcept_dt': item.get('rcept_dt'),
                                'report_nm': item.get('report_nm'),
                                'corp_cls': item.get('corp_cls'),
                            }
                        }
                        
                        event = self.normalize_event(raw_data)
                        if event:
                            events.append(event)
                    
                    except Exception as e:
                        logger.error(f"Error processing DART item: {e}")
                        continue
            
            # 메트릭 기록
            if self.metrics:
                latency_ms = (time.time() - start_time) * 1000
                self.metrics.record_fetch("dart", latency_ms)
            
            logger.info(f"Fetched {len(events)} events from DART")
            return events
        
        except httpx.HTTPStatusError as e:
            logger.error(f"DART API HTTP error: {e}")
            if self.metrics:
                self.metrics.record_error("dart", "http_error")
            return []
        except Exception as e:
            logger.error(f"DART fetch error: {e}")
            if self.metrics:
                self.metrics.record_error("dart", "unknown_error")
            return []
    
    def _parse_dart_date(self, date_str: Optional[str]) -> Optional[str]:
        """DART 날짜 형식 (YYYYMMDD)을 ISO 형식으로 변환"""
        if not date_str or len(date_str) != 8:
            return None
        try:
            dt = datetime.strptime(date_str, '%Y%m%d')
            return dt.isoformat()
        except:
            return None


