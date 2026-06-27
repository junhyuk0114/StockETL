# -*- coding: utf-8 -*-
"""
KRX pykrx 기반 투자자 매매동향 2년치 백필 스크립트
tb_investor_trading 에 기관/개인/외국인 순매수 데이터 적재.

실행:
  python3 etl/backfill_krx.py
  python3 etl/backfill_krx.py --start 20240101 --end 20260622
  python3 etl/backfill_krx.py --resume
"""
import os
import sys
import time
import json
import argparse
import pymysql
import pandas as pd
from datetime import datetime, date

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'kis_api'))
from kis_common import loadEnvFile, loadSecretFile, ENV_PATH, SECRET_PATH, sendTelegram

BASE_DIR        = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKPOINT_FILE = os.path.join(BASE_DIR, 'logs', 'backfill_krx_checkpoint.json')
KRX_SLEEP       = 0.3   # KRX 호출 간 딜레이
CHUNK_SIZE      = 500   # bulk UPSERT 단위

# ==============================================================
# 설정 로드 및 KRX 로그인
# ==============================================================
os.chdir(BASE_DIR)
envVars    = loadEnvFile(ENV_PATH)
secretVars = loadSecretFile(SECRET_PATH)

os.environ['KRX_ID'] = envVars.get('KRX_ID', '')
os.environ['KRX_PW'] = envVars.get('KRX_PW', '')

from pykrx import stock

dbHost = envVars.get('DB_HOST', '')
dbPort = int(envVars.get('DB_PORT', 3306))
dbUser = envVars.get('DB_USER', '')
dbPass = envVars.get('DB_PASS', '')
dbName = envVars.get('DB_NAME', '')

teleToken  = secretVars.get('TELEGRAM_TOKEN', '')
teleChatId = secretVars.get('CHAT_ID', '')

# ==============================================================
# 인수 파싱
# ==============================================================
parser = argparse.ArgumentParser(description='KRX 투자자 매매동향 백필')
parser.add_argument('--start',  type=str, default='20240622', help='시작일 YYYYMMDD')
parser.add_argument('--end',    type=str, default=date.today().strftime('%Y%m%d'), help='종료일 YYYYMMDD')
parser.add_argument('--resume', action='store_true', help='체크포인트에서 재개')
cliArgs = parser.parse_args()

print(f"[KRX백필] 실행: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"수집 범위: {cliArgs.start} ~ {cliArgs.end}")

# ==============================================================
# DB 연결 및 활성 종목 로드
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
    cur = dbConn.cursor()
    cur.execute("SELECT ticker FROM ticker_master WHERE is_active = 1")
    targetTickers = set(str(r[0]).zfill(6) for r in cur.fetchall())
    cur.close()
    print(f"활성 종목: {len(targetTickers)}개")
except Exception as e:
    print(f"종목 로드 실패: {e}")
    dbConn.close()
    sys.exit(1)

# ==============================================================
# 거래일 목록 조회
# ==============================================================
print("거래일 조회 중...")
try:
    tradingDates = (
        stock.get_index_ohlcv_by_date(cliArgs.start, cliArgs.end, '1001')
        .index.strftime('%Y%m%d').tolist()
    )
    print(f"거래일: {len(tradingDates)}일 ({tradingDates[0]} ~ {tradingDates[-1]})")
except Exception as e:
    print(f"거래일 조회 실패: {e}")
    dbConn.close()
    sys.exit(1)

# ==============================================================
# 체크포인트
# ==============================================================
def saveCheckpoint(idx):
    """
    현재 날짜 인덱스를 체크포인트 파일에 저장.
    """
    with open(CHECKPOINT_FILE, 'w', encoding='utf-8') as f:
        json.dump({'date_idx': idx, 'saved_at': datetime.now().isoformat()}, f)


def loadCheckpoint():
    """
    체크포인트 파일 로드. 없으면 0 반환.
    """
    if not os.path.exists(CHECKPOINT_FILE):
        return 0
    try:
        with open(CHECKPOINT_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        print(f"체크포인트 로드: date_idx={data['date_idx']} ({data.get('saved_at','')})")
        return data.get('date_idx', 0)
    except Exception as e:
        print(f"체크포인트 로드 실패 ({e}): 처음부터 시작")
        return 0


startIdx = loadCheckpoint() if cliArgs.resume else 0

# ==============================================================
# UPSERT SQL
# ==============================================================
UPSERT_SQL = """
    INSERT INTO tb_investor_trading
        (base_date, ticker,
         inst_net_amt, inst_net_vol,
         indv_net_amt, indv_net_vol,
         frgn_net_amt, frgn_net_vol,
         acml_vol, acml_tr_pbmn)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        inst_net_amt  = VALUES(inst_net_amt),
        inst_net_vol  = VALUES(inst_net_vol),
        indv_net_amt  = VALUES(indv_net_amt),
        indv_net_vol  = VALUES(indv_net_vol),
        frgn_net_amt  = VALUES(frgn_net_amt),
        frgn_net_vol  = VALUES(frgn_net_vol),
        acml_vol      = VALUES(acml_vol),
        acml_tr_pbmn  = VALUES(acml_tr_pbmn)
"""

# ==============================================================
# KRX 데이터 조회 함수
# ==============================================================
def fetchNetPurchases(dt, market, investor):
    """
    pykrx 투자자별 순매수 조회. 실패 시 빈 DataFrame 반환.
    """
    try:
        df = stock.get_market_net_purchases_of_equities_by_ticker(dt, dt, market, investor)
        time.sleep(KRX_SLEEP)
        return df
    except Exception as e:
        print(f"  [{dt}][{market}][{investor}] 오류: {e}")
        time.sleep(KRX_SLEEP)
        return pd.DataFrame()


def fetchOhlcv(dt, market):
    """
    pykrx 시장 전체 OHLCV 조회 (거래량/거래대금). 실패 시 빈 DataFrame 반환.
    """
    try:
        df = stock.get_market_ohlcv_by_ticker(dt, market)
        time.sleep(KRX_SLEEP)
        return df
    except Exception as e:
        print(f"  [{dt}][{market}] OHLCV 오류: {e}")
        time.sleep(KRX_SLEEP)
        return pd.DataFrame()


def bulkUpsert(conn, buffer):
    """
    buffer 를 tb_investor_trading에 executemany UPSERT. 성공 True, 실패 False.
    """
    if not buffer:
        return True
    try:
        cur = conn.cursor()
        cur.executemany(UPSERT_SQL, buffer)
        conn.commit()
        cur.close()
        return True
    except Exception as e:
        print(f"  [UPSERT 오류] {e}")
        conn.rollback()
        return False


# ==============================================================
# 백필 실행
# ==============================================================
totalDays  = len(tradingDates)
totalRows  = 0
failDays   = 0
startTime  = datetime.now()

print(f"\n[KRX백필] 거래일 {totalDays}일 처리 시작 (시작위치: {startIdx})")
print("-" * 50)

for i in range(startIdx, totalDays):
    dt     = tradingDates[i]
    buffer = []

    try:
        # 기관 순매수 (KOSPI + KOSDAQ)
        inst_kp = fetchNetPurchases(dt, 'KOSPI',  '기관합계')
        inst_kq = fetchNetPurchases(dt, 'KOSDAQ', '기관합계')
        inst    = pd.concat([inst_kp, inst_kq])
        inst    = inst[~inst.index.duplicated(keep='first')]

        # 개인 순매수
        indv_kp = fetchNetPurchases(dt, 'KOSPI',  '개인')
        indv_kq = fetchNetPurchases(dt, 'KOSDAQ', '개인')
        indv    = pd.concat([indv_kp, indv_kq])
        indv    = indv[~indv.index.duplicated(keep='first')]

        # 외국인 순매수
        frgn_kp = fetchNetPurchases(dt, 'KOSPI',  '외국인')
        frgn_kq = fetchNetPurchases(dt, 'KOSDAQ', '외국인')
        frgn    = pd.concat([frgn_kp, frgn_kq])
        frgn    = frgn[~frgn.index.duplicated(keep='first')]

        # OHLCV (거래량 / 거래대금)
        ohlcv_kp = fetchOhlcv(dt, 'KOSPI')
        ohlcv_kq = fetchOhlcv(dt, 'KOSDAQ')
        ohlcv    = pd.concat([ohlcv_kp, ohlcv_kq])
        ohlcv    = ohlcv[~ohlcv.index.duplicated(keep='first')]

        if inst.empty:
            failDays += 1
            continue

        # 활성 종목만 필터
        validTickers = [t for t in inst.index if t in targetTickers]
        if not validTickers:
            continue

        # 데이터 병합 및 버퍼 구성
        for j in range(0, len(validTickers)):
            ticker = validTickers[j]

            instRow  = inst.loc[ticker]  if ticker in inst.index  else None
            indvRow  = indv.loc[ticker]  if ticker in indv.index  else None
            frgnRow  = frgn.loc[ticker]  if ticker in frgn.index  else None
            ohlcvRow = ohlcv.loc[ticker] if ticker in ohlcv.index else None

            acmlVol = int(ohlcvRow['거래량']   if ohlcvRow is not None else 0)
            acmlAmt = int(ohlcvRow['거래대금'] if ohlcvRow is not None else 0)

            if acmlVol == 0:
                continue

            buffer.append((
                dt,
                ticker,
                int(instRow['순매수거래대금'] if instRow is not None else 0),
                int(instRow['순매수거래량']   if instRow is not None else 0),
                int(indvRow['순매수거래대금'] if indvRow is not None else 0),
                int(indvRow['순매수거래량']   if indvRow is not None else 0),
                int(frgnRow['순매수거래대금'] if frgnRow is not None else 0),
                int(frgnRow['순매수거래량']   if frgnRow is not None else 0),
                acmlVol,
                acmlAmt,
            ))

        bulkUpsert(dbConn, buffer)
        totalRows += len(buffer)

    except Exception as e:
        failDays += 1
        print(f"  [{dt}] 오류: {e}")

    # 진행 출력 (10일마다)
    if (i - startIdx + 1) % 10 == 0 or i == totalDays - 1:
        elapsed = int((datetime.now() - startTime).total_seconds())
        done    = i - startIdx + 1
        remain  = totalDays - i - 1
        eta     = int(remain * elapsed / done) if done > 0 else 0
        print(f"  진행: [{i+1}/{totalDays}] {dt} | 적재:{totalRows}행 | 실패:{failDays}일 | 경과:{elapsed}s | 잔여:{eta}s")

    # 20일마다 체크포인트 저장
    if (i - startIdx + 1) % 20 == 0:
        saveCheckpoint(i + 1)

# ==============================================================
# 완료
# ==============================================================
if os.path.exists(CHECKPOINT_FILE):
    os.remove(CHECKPOINT_FILE)

dbConn.close()
completedAt = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
elapsed     = int((datetime.now() - startTime).total_seconds())

msg = (
    f"✅ <b>[KRX백필] 완료</b>\n"
    f"범위: {cliArgs.start} ~ {cliArgs.end}\n"
    f"거래일: {totalDays}일 | 적재: {totalRows}행\n"
    f"실패: {failDays}일 | 소요: {elapsed}초\n"
    f"완료: {completedAt}"
)
sendTelegram(teleToken, teleChatId, msg)

print("-" * 50)
print(f"[KRX백필] 완료: {completedAt}")
print(f"  적재 행수: {totalRows}건")
print(f"  실패 일수: {failDays}일")
print(f"  소요 시간: {elapsed}초")
print("=" * 50)
