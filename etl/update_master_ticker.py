# -*- coding: utf-8 -*-
"""
종목 마스터 갱신 스크립트 (FinanceDataReader)
크론탭: 0 8 * * 1-5  (평일 08:00, 장 시작 1시간 전)
- KOSPI + KOSDAQ 전 종목 → ticker_master UPSERT
- 신규 상장 / 상장 폐지 → ticker_history 기록
"""
import os
import sys
from datetime import datetime, timedelta

import requests
import pandas as pd
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'kis_api'))
from kis_common import (
    ENV_PATH, SECRET_PATH,
    loadEnvFile, loadSecretFile, sendTelegram
)

# ==============================================================
# STEP 1 - 설정 파일 로드
# ==============================================================
print(f"[마스터 갱신] 실행 시각: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

envVars    = loadEnvFile(ENV_PATH)
secretVars = loadSecretFile(SECRET_PATH)

dbHost = envVars.get('DB_HOST', '')
dbPort = int(envVars.get('DB_PORT', 3306))
dbUser = envVars.get('DB_USER', '')
dbPass = envVars.get('DB_PASS', '')
dbName = envVars.get('DB_NAME', '')

teleToken  = secretVars.get('TELEGRAM_TOKEN', '')
teleChatId = secretVars.get('CHAT_ID', '')

# ==============================================================
# STEP 2 - DB 연결
# ==============================================================
engineUrl = f"mysql+pymysql://{dbUser}:{quote_plus(dbPass)}@{dbHost}:{dbPort}/{dbName}?charset=utf8mb4"
engine = create_engine(engineUrl, echo=False)

try:
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    print(f"DB 연결 성공: {dbHost}:{dbPort}/{dbName}")
except Exception as e:
    print(f"DB 연결 실패: {e}")
    sys.exit(1)

# ==============================================================
# STEP 3 - 테이블 생성 (최초 1회, 이후 no-op)
# ==============================================================
DDL_MASTER = """
CREATE TABLE IF NOT EXISTS `ticker_master` (
    `ticker`      VARCHAR(10)   NOT NULL,
    `name`        VARCHAR(100),
    `market`      VARCHAR(10),
    `first_seen`  DATE,
    `last_seen`   DATE,
    `is_active`   TINYINT(1)   DEFAULT 1,
    PRIMARY KEY (`ticker`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

DDL_HISTORY = """
CREATE TABLE IF NOT EXISTS `ticker_history` (
    `id`      INT           NOT NULL AUTO_INCREMENT,
    `date`    DATE          NOT NULL,
    `ticker`  VARCHAR(10)   NOT NULL,
    `name`    VARCHAR(100),
    `market`  VARCHAR(10),
    `event`   VARCHAR(20)   NOT NULL,
    PRIMARY KEY (`id`),
    KEY `idx_date_ticker` (`date`, `ticker`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

with engine.connect() as conn:
    conn.execute(text(DDL_MASTER))
    conn.execute(text(DDL_HISTORY))
    conn.commit()

# ==============================================================
# STEP 4 - KRX 전 종목 조회 (KOSPI + KOSDAQ)
# ==============================================================
def fetchAllTickers():
    """KRX GitHub 캐시에서 KOSPI + KOSDAQ 전 종목 조회 (최대 7일 소급 fallback)."""
    krxHeaders = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Referer": "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd"
    }
    metaUrl = ("http://data.krx.co.kr/comm/bldAttendant/executeForResourceBundle.cmd"
               "?baseName=krx.mdc.i18n.component&key=B128.bld")
    r = requests.get(metaUrl, headers=krxHeaders, timeout=10)
    dateStr  = r.json()["result"]["output"][0]["max_work_dt"]
    baseDate = datetime.strptime(dateStr, "%Y%m%d")

    cacheBase = ("https://raw.githubusercontent.com/FinanceData/"
                 "fdr_krx_data_cache/refs/heads/master/data/listing/krx/{}.csv")
    dfAll = None
    for i in range(0, 7):
        candidate = baseDate - timedelta(days=i)
        cacheUrl  = cacheBase.format(candidate.strftime("%Y-%m-%d"))
        if requests.head(cacheUrl, timeout=10).status_code == 200:
            dfAll = pd.read_csv(cacheUrl, index_col=0,
                                dtype={"Code": str, "Dept": str,
                                       "ChangeCode": str, "MarketId": str})
            dfAll = dfAll.reset_index(drop=True)
            break

    if dfAll is None:
        raise ValueError(f"GitHub 캐시에서 유효한 KRX 종목 파일을 찾지 못했습니다 (기준일: {baseDate.strftime('%Y-%m-%d')})")

    df_kospi        = dfAll[dfAll["MarketId"] == "STK"][["Code", "Name"]].copy()
    df_kospi["Market"] = "KOSPI"
    df_kosdaq       = dfAll[dfAll["MarketId"] == "KSQ"][["Code", "Name"]].copy()
    df_kosdaq["Market"] = "KOSDAQ"

    df_all = pd.concat([df_kospi, df_kosdaq], ignore_index=True)
    df_all.dropna(subset=["Code", "Name"], inplace=True)
    df_all["Code"] = df_all["Code"].astype(str).str.zfill(6)
    df_all.drop_duplicates(subset=["Code"], inplace=True)
    return df_all.reset_index(drop=True)

try:
    todayDf   = fetchAllTickers()
    kospiCnt  = int((todayDf["Market"] == "KOSPI").sum())
    kosdaqCnt = int((todayDf["Market"] == "KOSDAQ").sum())
    totalCnt  = len(todayDf)
    print(f"조회 완료 — KOSPI: {kospiCnt:,}개 / KOSDAQ: {kosdaqCnt:,}개 / 합계: {totalCnt:,}개")
except Exception as e:
    print(f"종목 조회 실패: {e}")
    sys.exit(1)

# ==============================================================
# STEP 5 - DB 마스터 갱신 (UPSERT + 이력 기록)
# ==============================================================
today    = datetime.now().strftime("%Y-%m-%d")
todaySet = set(todayDf["Code"].tolist())

with engine.connect() as conn:
    rows = conn.execute(
        text("SELECT ticker FROM ticker_master WHERE is_active = 1")
    ).fetchall()
prevActive = {r[0] for r in rows}

newCodes     = todaySet - prevActive
removedCodes = prevActive - todaySet

nameMap   = dict(zip(todayDf["Code"], todayDf["Name"]))
marketMap = dict(zip(todayDf["Code"], todayDf["Market"]))
historyRows = []

for code in sorted(newCodes):
    historyRows.append({
        "date": today, "ticker": code,
        "name":   nameMap.get(code, ""),
        "market": marketMap.get(code, ""),
        "event":  "added"
    })

if removedCodes:
    with engine.connect() as conn:
        result = conn.execute(
            text("SELECT ticker, name, market FROM ticker_master "
                 "WHERE ticker IN :codes"),
            {"codes": tuple(removedCodes) if len(removedCodes) > 1
                      else (list(removedCodes)[0],)}
        ).fetchall()
    oldInfo = {r[0]: (r[1], r[2]) for r in result}
    for code in sorted(removedCodes):
        nm, mk = oldInfo.get(code, ("", ""))
        historyRows.append({
            "date": today, "ticker": code,
            "name": nm, "market": mk, "event": "removed"
        })

if historyRows:
    with engine.connect() as conn:
        conn.execute(
            text("INSERT INTO ticker_history (date, ticker, name, market, event) "
                 "VALUES (:date, :ticker, :name, :market, :event)"),
            historyRows
        )
        conn.commit()

upsertRows = [
    {"ticker": r["Code"], "name": r["Name"], "market": r["Market"],
     "first_seen": today, "last_seen": today}
    for _, r in todayDf.iterrows()
]
with engine.connect() as conn:
    conn.execute(
        text("""
            INSERT INTO ticker_master
                (ticker, name, market, first_seen, last_seen, is_active)
            VALUES
                (:ticker, :name, :market, :first_seen, :last_seen, 1)
            ON DUPLICATE KEY UPDATE
                name       = VALUES(name),
                market     = VALUES(market),
                last_seen  = VALUES(last_seen),
                is_active  = 1
        """),
        upsertRows
    )
    conn.commit()

if removedCodes:
    with engine.connect() as conn:
        for code in removedCodes:
            conn.execute(
                text("UPDATE ticker_master "
                     "SET is_active=0, last_seen=:today WHERE ticker=:t"),
                {"today": today, "t": code}
            )
        conn.commit()

# ==============================================================
# STEP 6 - 결과 출력 및 텔레그램 알림
# ==============================================================
engine.dispose()
completedAt = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

if newCodes:
    print(f"신규 상장 ({len(newCodes)}개): {sorted(newCodes)[:10]}"
          + ("..." if len(newCodes) > 10 else ""))
if removedCodes:
    print(f"상장 폐지 ({len(removedCodes)}개): {sorted(removedCodes)[:10]}"
          + ("..." if len(removedCodes) > 10 else ""))
if not newCodes and not removedCodes:
    print("변경 없음 — 마스터 최신 상태")

changeNote = ""
if newCodes:
    changeNote += f"신규: {len(newCodes)}개  "
if removedCodes:
    changeNote += f"폐지: {len(removedCodes)}개  "
if not changeNote:
    changeNote = "변경 없음"

msg = (
    f"📋 <b>[종목 마스터] 갱신 완료</b>\n"
    f"일자: {today}\n"
    f"KOSPI: {kospiCnt:,}개 / KOSDAQ: {kosdaqCnt:,}개 / 합계: {totalCnt:,}개\n"
    f"{changeNote}\n"
    f"완료: {completedAt}"
)
sendTelegram(teleToken, teleChatId, msg)

print("=" * 50)
print(f"마스터 갱신 완료: {completedAt}")
print(f"   전체: {totalCnt:,}개 (KOSPI {kospiCnt:,} / KOSDAQ {kosdaqCnt:,})")
print(f"   {changeNote}")
print("=" * 50)
