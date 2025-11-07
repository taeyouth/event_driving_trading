"""공통 이벤트 스키마 정의"""

from datetime import datetime
from typing import Optional, List, Dict, Any
from uuid import uuid4
import pydantic


class SocialMetrics(pydantic.BaseModel):
    """소셜 미디어 메트릭"""
    like: int = 0
    share: int = 0
    comment: int = 0


class RawEvent(pydantic.BaseModel):
    """Raw 이벤트 공통 스키마"""
    event_id: str = pydantic.Field(default_factory=lambda: str(uuid4()))
    source: str  # rss, news_api, dart, sns, schedule
    collected_at: int  # epoch_ms (KST 기준)
    event_time: int  # epoch_ms (원 발행시각, 없으면 collected_at)
    lang_hint: Optional[str] = None  # ko, en 등
    title: Optional[str] = None
    body: Optional[str] = None
    url: Optional[str] = None  # canonicalized
    author: Optional[str] = None
    social_metrics: Optional[SocialMetrics] = None
    tags_raw: List[str] = pydantic.Field(default_factory=list)
    source_meta: Dict[str, Any] = pydantic.Field(default_factory=dict)

    @pydantic.field_validator("source")
    @classmethod
    def validate_source(cls, v: str) -> str:
        allowed = {"rss", "news_api", "dart", "sns", "schedule"}
        if v not in allowed:
            raise ValueError(f"source must be one of {allowed}")
        return v

    class Config:
        """Pydantic 설정"""
        json_encoders = {
            datetime: lambda v: int(v.timestamp() * 1000)
        }


