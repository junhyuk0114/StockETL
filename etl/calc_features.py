# -*- coding: utf-8 -*-
"""
수급 분석 파생 피처 계산 스크립트
크론탭: 0 18 * * 1-5  (평일 18:00 KST, fetch_investor_daily.py 완료 후)

tb_investor_trading 의 raw 데이터를 읽어 파생 피처를 계산하고
tb_supply_demand_feature 에 UPSERT합니다.

실행 (기본: 오늘 날짜 피처만 계산):
  python3 calc_features.py

전체 재계산 (백필 후 초기 피처 일괄 생성):
  python3 calc_features.py --full-recalc

특정 날짜 재계산:
  python3 calc_features.py --date 20260614
"""
import os
import sys
import argparse
import pymysql
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'kis_api'))
from kis_common import (
    ENV_PATH, SECRET_PATH, TOKEN_CACHE_PATH,
    loadEnvFile, loadSecretFile, sendTelegram
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

UPSERT_SQL = """
    INSERT INTO tb_supply_demand_feature
        (base_date, ticker,
         inst_strength, indv_strength, frgn_strength, divergence_score,
         inst_net_5d, inst_net_20d,
         indv_net_5d, indv_net_20d,
         frgn_net_5d, frgn_net_20d,
         rolling_corr_20d,
         inst_ma5_net, inst_ma20_net,
         indv_ma5_net, indv_ma20_net,
         inst_cross_signal, indv_cross_signal)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        inst_strength      = VALUES(inst_strength),
        indv_strength      = VALUES(indv_strength),
        frgn_strength      = VALUES(frgn_strength),
        divergence_score   = VALUES(divergence_score),
        inst_net_5d        = VALUES(inst_net_5d),
        inst_net_20d       = VALUES(inst_net_20d),
        indv_net_5d        = VALUES(indv_net_5d),
        indv_net_20d       = VALUES(indv_net_20d),
        frgn_net_5d        = VALUES(frgn_net_5d),
        frgn_net_20d       = VALUES(frgn_net_20d),
        rolling_corr_20d   = VALUES(rolling_corr_20d),
        inst_ma5_net       = VALUES(inst_ma5_net),
        inst_ma20_net      = VALUES(inst_ma20_net),
        indv_ma5_net       = VALUES(indv_ma5_net),
        indv_ma20_net      = VALUES(indv_ma20_net),
        inst_cross_signal  = VALUES(inst_cross_signal),
        indv_cross_signal  = VALUES(indv_cross_signal)
"""

# ==============================================================
# 인수 파싱
# ==============================================================
parser = argparse.ArgumentParser(description="수급 파생 피처 계산")
parser.add_argument('--date', type=str, default=None,
                    help='계산 기준일 YYYYMMDD (미지정 시 오늘)')
parser.add_argument('--full-recalc', action='store_true',
                    help='tb_investor_trading 전체 날짜 재계산')
cliArgs = parser.parse_args()

# ==============================================================
# STEP 1 - 설정 파일 로드
# ==============================================================
os.chdir(BASE_DIR)
print(f"[피처계산] 실행 시각: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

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
# STEP 2 - 기준일 결정 및 로드 범위 설정
# ==============================================================
if cliArgs.date:
    targetDate = cliArgs.date
else:
    targetDate = datetime.now().strftime('%Y%m%d')

# 20일 Rolling 계산에 필요한 최소 과거 일수 (영업일 기준 여유 포함)
LOOKBACK_DAYS = 30

if cliArgs.full_recalc:
    fromDate = '19000101'   # 전체 조회
    print(f"전체 재계산 모드: tb_investor_trading 전 기간")
else:
    fromDt   = (datetime.strptime(targetDate, '%Y%m%d') - timedelta(days=LOOKBACK_DAYS * 2))
    fromDate = fromMt = fromDt.strftime('%Y%m%d')
    print(f"기준일: {targetDate} | 로드 범위: {fromDate} ~ {targetDate}")

# ==============================================================
# STEP 3 - DB 연결 및 raw 데이터 로드
# ==============================================================
try:
    dbConn = pymysql.connect(
        host=dbHost, port=dbPort, user=dbUser,
        password=dbPass, database=dbName, charset='utf8mb4'
    )
    print(f"DB 연결 성공: {dbHost}:{dbPort}/{dbName}")
except Exception as e:
    print(f"DB 연결 실패: {e}")
    sys.exit(1)

try:
    query = """
        SELECT base_date, ticker,
               inst_net_amt, indv_net_amt, frgn_net_amt, acml_tr_pbmn
        FROM tb_investor_trading
        WHERE base_date >= %s
          AND base_date <= %s
        ORDER BY ticker, base_date
    """
    endDate = targetDate if not cliArgs.full_recalc else '99991231'
    df = pd.read_sql(query, dbConn, params=(fromDate, endDate))
    print(f"원본 데이터 로드: {len(df)}행 | 종목: {df['ticker'].nunique()}개")
except Exception as e:
    print(f"데이터 로드 실패: {e}")
    dbConn.close()
    sys.exit(1)

if df.empty:
    print("계산할 데이터 없음. 종료.")
    dbConn.close()
    sys.exit(0)

# ==============================================================
# STEP 4 - 피처 계산 함수 정의
# ==============================================================
def calcStrength(df):
    """
    수급 강도 (순매수 금액 / 총 거래대금) 계산.
    총 거래대금이 0인 경우 NaN 처리.
    """
    trAmt = df['acml_tr_pbmn'].replace(0, np.nan)
    df['inst_strength']    = (df['inst_net_amt'] / trAmt).round(6)
    df['indv_strength']    = (df['indv_net_amt'] / trAmt).round(6)
    df['frgn_strength']    = (df['frgn_net_amt'] / trAmt).round(6)
    df['divergence_score'] = (df['inst_strength'] - df['indv_strength']).round(6)
    return df


def calcRolling(df):
    """
    5일/20일 Rolling SUM, Rolling MA, Rolling 상관계수 계산.
    min_periods=4(5일), 16(20일) 로 NaN 최소화.
    """
    # 누적 순매수 (Rolling SUM)
    df['inst_net_5d']  = df['inst_net_amt'].rolling(window=5,  min_periods=4).sum()
    df['inst_net_20d'] = df['inst_net_amt'].rolling(window=20, min_periods=16).sum()
    df['indv_net_5d']  = df['indv_net_amt'].rolling(window=5,  min_periods=4).sum()
    df['indv_net_20d'] = df['indv_net_amt'].rolling(window=20, min_periods=16).sum()
    df['frgn_net_5d']  = df['frgn_net_amt'].rolling(window=5,  min_periods=4).sum()
    df['frgn_net_20d'] = df['frgn_net_amt'].rolling(window=20, min_periods=16).sum()

    # 이동평균 (Rolling MEAN)
    df['inst_ma5_net']  = df['inst_net_amt'].rolling(window=5,  min_periods=4).mean()
    df['inst_ma20_net'] = df['inst_net_amt'].rolling(window=20, min_periods=16).mean()
    df['indv_ma5_net']  = df['indv_net_amt'].rolling(window=5,  min_periods=4).mean()
    df['indv_ma20_net'] = df['indv_net_amt'].rolling(window=20, min_periods=16).mean()

    # 기관-개인 20일 Pearson 상관계수
    df['rolling_corr_20d'] = (
        df['inst_net_amt']
        .rolling(window=20, min_periods=16)
        .corr(df['indv_net_amt'])
        .round(5)
    )
    return df


def calcCrossSignal(df):
    """
    MA5-MA20 골든크로스(+1)/데드크로스(-1) 신호 계산.
    전일 대비 5MA가 20MA를 상향 돌파하면 +1, 하향 돌파하면 -1.
    """
    # 기관 교차 신호
    instPrevAbove = df['inst_ma5_net'].shift(1) >= df['inst_ma20_net'].shift(1)
    instCurrAbove = df['inst_ma5_net'] >= df['inst_ma20_net']
    df['inst_cross_signal'] = 0
    df.loc[~instPrevAbove & instCurrAbove,  'inst_cross_signal'] = 1   # 골든크로스
    df.loc[ instPrevAbove & ~instCurrAbove, 'inst_cross_signal'] = -1  # 데드크로스

    # 개인 교차 신호
    indvPrevAbove = df['indv_ma5_net'].shift(1) >= df['indv_ma20_net'].shift(1)
    indvCurrAbove = df['indv_ma5_net'] >= df['indv_ma20_net']
    df['indv_cross_signal'] = 0
    df.loc[~indvPrevAbove & indvCurrAbove,  'indv_cross_signal'] = 1
    df.loc[ indvPrevAbove & ~indvCurrAbove, 'indv_cross_signal'] = -1

    return df


def toIntSafe(val):
    """
    NaN/None → None, 그 외 → int 변환.
    MySQL BIGINT NULL 적재 용.
    """
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return None
    return int(val)


def toFloatSafe(val):
    """
    NaN/None → None, 그 외 → float 변환.
    MySQL DECIMAL NULL 적재 용.
    """
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return None
    return float(val)


# ==============================================================
# STEP 5 - 종목별 피처 계산
# ==============================================================
tickers     = df['ticker'].unique().tolist()
totalTicker = len(tickers)
print(f"\n[피처계산] {totalTicker}개 종목 처리 시작")
print("-" * 50)

allFeatures = []

for i in range(0, len(tickers)):
    ticker  = tickers[i]
    dfTick  = df[df['ticker'] == ticker].copy().reset_index(drop=True)
    dfTick  = dfTick.sort_values('base_date').reset_index(drop=True)

    try:
        dfTick = calcStrength(dfTick)
        dfTick = calcRolling(dfTick)
        dfTick = calcCrossSignal(dfTick)

        # 전체 재계산이면 모든 날짜, 일별 실행이면 targetDate만 추출
        if cliArgs.full_recalc:
            targetRows = dfTick
        else:
            targetRows = dfTick[dfTick['base_date'] == targetDate]

        for j in range(0, len(targetRows)):
            row = targetRows.iloc[j]
            allFeatures.append((
                str(row['base_date']),
                str(row['ticker']),
                toFloatSafe(row.get('inst_strength')),
                toFloatSafe(row.get('indv_strength')),
                toFloatSafe(row.get('frgn_strength')),
                toFloatSafe(row.get('divergence_score')),
                toIntSafe(row.get('inst_net_5d')),
                toIntSafe(row.get('inst_net_20d')),
                toIntSafe(row.get('indv_net_5d')),
                toIntSafe(row.get('indv_net_20d')),
                toIntSafe(row.get('frgn_net_5d')),
                toIntSafe(row.get('frgn_net_20d')),
                toFloatSafe(row.get('rolling_corr_20d')),
                toIntSafe(row.get('inst_ma5_net')),
                toIntSafe(row.get('inst_ma20_net')),
                toIntSafe(row.get('indv_ma5_net')),
                toIntSafe(row.get('indv_ma20_net')),
                int(row.get('inst_cross_signal', 0)),
                int(row.get('indv_cross_signal', 0))
            ))

    except Exception as e:
        if i < 5:
            print(f"  [{ticker}] 피처 계산 오류: {e}")

    if (i + 1) % 500 == 0:
        print(f"  진행: [{i+1}/{totalTicker}] | 생성 피처: {len(allFeatures)}행")

print(f"\n피처 계산 완료: {len(allFeatures)}행 생성")

# ==============================================================
# STEP 6 - 피처 DB UPSERT (500건 단위 bulk)
# ==============================================================
CHUNK_SIZE   = 500
upsertCount  = 0
upsertErrors = 0

print(f"[피처 UPSERT] {len(allFeatures)}행 → tb_supply_demand_feature")

for i in range(0, len(allFeatures), CHUNK_SIZE):
    chunk = allFeatures[i: i + CHUNK_SIZE]
    try:
        cur = dbConn.cursor()
        cur.executemany(UPSERT_SQL, chunk)
        dbConn.commit()
        cur.close()
        upsertCount += len(chunk)
    except Exception as e:
        upsertErrors += len(chunk)
        print(f"  [UPSERT 오류] chunk {i}: {e}")
        dbConn.rollback()

print(f"UPSERT 완료: {upsertCount}건 성공 / {upsertErrors}건 실패")

# ==============================================================
# STEP 7 - 완료 알림
# ==============================================================
dbConn.close()
completedAt = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
modeLabel   = "전체재계산" if cliArgs.full_recalc else f"일별({targetDate})"

msg = (
    f"🧮 <b>[피처계산] 완료</b>\n"
    f"모드: {modeLabel}\n"
    f"종목: {totalTicker}개 | 피처 행: {upsertCount}건\n"
    f"오류: {upsertErrors}건\n"
    f"완료: {completedAt}"
)
sendTelegram(teleToken, teleChatId, msg)

print("=" * 50)
print(f"[피처계산] 완료: {completedAt}")
print(f"  모드      : {modeLabel}")
print(f"  피처 적재 : {upsertCount}건")
print(f"  오류      : {upsertErrors}건")
print("=" * 50)
