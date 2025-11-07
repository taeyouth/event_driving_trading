# Raw Events Ingestor

이벤트 기반 국내주식 트레이딩을 위한 원천 이벤트 수집 시스템

## 개요

`raw_events_ingestor`는 RSS/뉴스, 전자공시(DART), SNS 키워드 스트림, 스포츠·엔터테인먼트 일정 등 다양한 소스에서 원천 이벤트를 실시간 또는 준실시간으로 수집하여 Kafka 토픽으로 발행하는 시스템입니다.

## 주요 기능

- **다양한 소스 지원**: RSS, News API, DART, SNS, Schedule
- **중복 제거**: URL/제목/이벤트시각 기반 메모리 캐시 중복 필터링
- **URL 정규화**: UTM 파라미터 제거, 도메인 정규화
- **고가용성**: 재시도 정책, rate limiting, 에러 핸들링
- **메트릭 수집**: Prometheus 메트릭 지원
- **확장성**: 소스별 독립적 스레드, 선형 확장 가능

## 설치

### 요구사항

- Python 3.9+
- Kafka 브로커
- 필요한 API 키 (News API, DART 등)

### 의존성 설치

```bash
pip install -r requirements.txt
```

### 환경변수 설정

`env.example`을 복사하여 `.env` 파일을 생성하고 필요한 값을 설정하세요:

```bash
# Windows
copy env.example .env

# Linux/Mac
cp env.example .env
```

주요 설정 항목:
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka 브로커 주소
- `NEWS_API_KEY`: News API 키 (선택)
- `DART_API_KEY`: DART API 키 (선택)
- `RSS_FEEDS`: RSS 피드 URL 목록 (쉼표로 구분)

## 사용법

### 기본 실행

```bash
# 방법 1: 직접 실행
python -m src.raw_events_ingestor.ingestor

# 방법 2: 실행 스크립트 사용
python run_ingestor.py
```

### 소스별 설정

각 소스는 환경변수를 통해 활성화/비활성화 및 설정이 가능합니다:

- **RSS**: `RSS_FEEDS`에 피드 URL 목록 설정
- **News API**: `NEWS_API_KEY`와 `NEWS_KEYWORDS` 설정
- **DART**: `DART_API_KEY` 설정
- **SNS**: `SNS_STREAM_ENDPOINT`와 `SNS_KEYWORDS` 설정
- **Schedule**: `SCHEDULE_ENDPOINT` 설정

## 아키텍처

### 구성 요소

```
src/raw_events_ingestor/
├── __init__.py
├── schemas.py           # 공통 이벤트 스키마
├── config.py            # 설정 관리
├── kafka_producer.py    # Kafka 프로듀서
├── deduplicator.py      # 중복 필터
├── url_utils.py         # URL 정규화
├── metrics.py           # 메트릭 수집
├── ingestor.py          # 메인 오케스트레이터
└── sources/
    ├── base.py          # 소스 베이스 클래스
    ├── rss.py           # RSS 수집기
    ├── news_api.py      # News API 수집기
    ├── dart.py          # DART 수집기
    ├── sns.py           # SNS 수집기
    └── schedule.py      # Schedule 수집기
```

### 데이터 흐름

1. **수집**: 각 소스별 스레드에서 주기적으로 이벤트 fetch
2. **정규화**: Raw 데이터를 `RawEvent` 스키마로 변환
3. **중복 필터링**: URL/제목/이벤트시각 기반 중복 체크
4. **발행**: Kafka 토픽 `raw_events.{source}`로 publish

### 이벤트 스키마

```json
{
  "event_id": "uuidv4",
  "source": "rss|news_api|dart|sns|schedule",
  "collected_at": 1234567890123,
  "event_time": 1234567890123,
  "lang_hint": "ko",
  "title": "이벤트 제목",
  "body": "본문 내용",
  "url": "https://example.com/article",
  "author": "작성자",
  "social_metrics": {
    "like": 10,
    "share": 5,
    "comment": 3
  },
  "tags_raw": ["태그1", "태그2"],
  "source_meta": {}
}
```

## 테스트

### 단위 테스트 실행

```bash
pytest tests/
```

### 특정 테스트 실행

```bash
pytest tests/test_url_utils.py
pytest tests/test_deduplicator.py
pytest tests/test_sources.py
```

## 성능

- **처리량**: 10k 이벤트/분 수준의 선형 확장성
- **지연시간**: 수집→토픽 publish 1-5초
- **중복 필터**: 메모리 기반 LRU 캐시 (최대 100k 항목)
- **메트릭**: Prometheus 엔드포인트 `/metrics` (기본 포트 9090)

## 메트릭

Prometheus 메트릭:
- `ingestor_fetch_latency_ms`: 소스별 fetch 지연시간
- `ingestor_publish_total`: Kafka publish 수 (성공/실패)
- `ingestor_dedup_hits_total`: 중복 필터 히트 수
- `ingestor_errors_total`: 에러 발생 수
- `ingestor_cache_size`: 중복 필터 캐시 크기

## 보안 고려사항

- API 키는 환경변수 또는 Secrets Manager 사용
- 네트워크 타임아웃 및 재시도 정책 적용
- 로깅 시 개인정보 제거 (구현 필요)

## 개발

### 코드 구조

- **설정**: `pydantic-settings`를 사용한 타입 안전 설정 관리
- **재시도**: `tenacity`를 사용한 지수 백오프 재시도
- **HTTP 클라이언트**: `httpx`를 사용한 동기/비동기 지원
- **메트릭**: `prometheus-client`를 사용한 메트릭 수집

### 새로운 소스 추가

1. `sources/` 디렉토리에 새 소스 클래스 생성
2. `BaseSource`를 상속받아 `fetch_events()` 구현
3. `ingestor.py`의 `_init_sources()`에 등록

## 라이선스

MIT

