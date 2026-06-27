# StockETL

KOSPI/KOSDAQ 전 종목의 **투자자별 매매동향(기관·개인·외인)** 을 KIS OpenAPI와 pykrx(KRX)로 수집하고, 수급 분석 파생 피처를 계산하는 ETL 파이프라인입니다.

## 데이터 흐름

```
[KIS OpenAPI]  [KRX (pykrx)]
      │               │
      └──────┬─────────┘
             ▼
     ETL 수집 스크립트
             │
             ▼
       [MySQL DB]
   ├── tb_investor_trading       ← 투자자별 순매수 (raw)
   └── tb_supply_demand_feature  ← 파생 피처 (강도·Rolling·신호)
```

## 프로젝트 구조

```
StockETL/
├── kis_api/
│   └── kis_common.py             # KIS API 공통 유틸 (토큰·재시도·텔레그램)
├── etl/
│   ├── create_tables.py          # DB 테이블 생성 (최초 1회)
│   ├── update_master_ticker.py   # KOSPI/KOSDAQ 종목 마스터 갱신 (매일 08:00)
│   ├── fetch_investor_daily.py   # 투자자별 수급 수집 (매일 17:30)
│   ├── backfill_historical.py    # 과거 2년치 백필 (KIS API)
│   ├── backfill_krx.py           # 과거 백필 (pykrx, 날짜별 일괄)
│   └── calc_features.py          # 파생 피처 계산 (매일 18:00)
├── docs/                         # 설계 문서 (아키텍처·운영·로드맵)
├── .env.example                  # DB 접속 정보 템플릿
├── secret.json.example           # KIS API 키 템플릿
└── requirements.txt
```

## 빠른 시작

```bash
# 1. 패키지 설치
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. 설정 파일 생성
cp .env.example .env          # DB 접속 정보 입력
cp secret.json.example secret.json  # KIS API 키 입력

# 3. 테이블 생성
python3 etl/create_tables.py

# 4. 종목 마스터 초기화
python3 etl/update_master_ticker.py

# 5. 과거 데이터 백필 (최초 1회)
python3 etl/backfill_historical.py

# 6. 피처 전체 재계산
python3 etl/calc_features.py --full-recalc
```

## crontab 등록

```
0  8  * * 1-5  python3 /path/to/etl/update_master_ticker.py
30 17 * * 1-5  python3 /path/to/etl/fetch_investor_daily.py
0  18 * * 1-5  python3 /path/to/etl/calc_features.py
```

## 요구사항

- Python 3.10+
- MySQL 5.7+ / MariaDB 10.5+
- KIS OpenAPI 앱키 ([발급](https://apiportal.koreainvestment.com))
- 텔레그램 봇 토큰 (선택 — 없어도 동작)

상세 내용은 [`docs/`](docs/00_overview.md) 참고.
