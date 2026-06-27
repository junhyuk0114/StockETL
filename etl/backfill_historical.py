# -*- coding: utf-8 -*-
"""
KIS API 투자자별 매매동향 과거 2년치 백필 스크립트
최초 1회 실행. 이후 일별 수집은 fetch_investor_daily.py 사용.

실행 (기본: 오늘로부터 2년 전 ~ 오늘):
  nohup python3 backfill_historical.py >> ../logs/backfill_$(date +%Y%m%d).log 2>&1 &

날짜 범위 지정:
  python3 backfill_historical.py --start 20240101 --end 20260616

중단 후 재개:
  python3 backfill_historical.py --resume
"""
import os
import sys
import time
import json
import argparse
import pymysql
from datetime import datetime, date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'kis_api'))
from kis_common import (
    ENV_PATH, SECRET_PATH, TOKEN_CACHE_PATH,
    loadEnvFile, loadSecretFile, getKisToken,
    retryGet, sendTelegram
)

BASE_DIR        = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKPOINT_FILE = os.path.join(BASE_DIR, "logs", "backfill_checkpoint.json")
KIS_SLEEP       = 0.1   # 백필 중 여유있게 0.1s (안정성 우선)
MAX_RETRY       = 7
CHUNK_SIZE      = 500   # bulk UPSERT 단위
DAYS_PER_CHUNK  = 90    # 1회 API 호출 날짜 범위 (영업일 기준 ~63일)

UPSERT_SQL = """
    INSERT INTO tb_investor_trading
        (base_date, ticker,
         inst_net_amt, inst_net_vol,
         indv_net_amt, indv_net_vol,
         frgn_net_amt, frgn_net_vol,
         acml_vol, acml_tr_pbmn)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        inst_net_amt = VALUES(inst_net_amt),
        inst_net_vol = VALUES(inst_net_vol),
        indv_net_amt = VALUES(indv_net_amt),
        indv_net_vol = VALUES(indv_net_vol),
        frgn_net_amt = VALUES(frgn_net_amt),
        frgn_net_vol = VALUES(frgn_net_vol),
        acml_vol     = VALUES(acml_vol),
        acml_tr_pbmn = VALUES(acml_tr_pbmn)
"""

# ==============================================================
# 인수 파싱
# ==============================================================
parser = argparse.ArgumentParser(description="KIS 투자자 매매동향 과거 데이터 백필")
parser.add_argument('--start', type=str, default=None,
                    help='수집 시작일 YYYYMMDD (미지정 시 2년 전)')
parser.add_argument('--end', type=str, default=None,
                    help='수집 종료일 YYYYMMDD (미지정 시 오늘)')
parser.add_argument('--resume', action='store_true',
                    help='체크포인트에서 재개')
cliArgs = parser.parse_args()

# ==============================================================
# STEP 1 - 설정 파일 로드
# ==============================================================
os.chdir(BASE_DIR)
print(f"[백필] 실행 시각: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

envVars    = loadEnvFile(ENV_PATH)
secretVars = loadSecretFile(SECRET_PATH)

dbHost = envVars.get('DB_HOST', '')
dbPort = int(envVars.get('DB_PORT', 3306))
dbUser = envVars.get('DB_USER', '')
dbPass = envVars.get('DB_PASS', '')
dbName = envVars.get('DB_NAME', '')

kisAppKey    = secretVars.get('KIS_APPKEY', '')
kisAppSecret = secretVars.get('KIS_APPSECRET', '')
urlBase      = secretVars.get('URL_BASE', '')
teleToken    = secretVars.get('TELEGRAM_TOKEN', '')
teleChatId   = secretVars.get('CHAT_ID', '')

# ==============================================================
# STEP 2 - KIS 토큰 발급
# ==============================================================
kisToken = getKisToken(kisAppKey, kisAppSecret, urlBase, TOKEN_CACHE_PATH)
if not kisToken:
    print("토큰 발급 실패. 종료.")
    sys.exit(1)

# ==============================================================
# STEP 3 - 날짜 범위 결정
# ==============================================================
today = date.today()

if cliArgs.start:
    startDate = datetime.strptime(cliArgs.start, '%Y%m%d').date()
else:
    startDate = today - timedelta(days=730)   # 기본값: 2년 전

if cliArgs.end:
    endDate = datetime.strptime(cliArgs.end, '%Y%m%d').date()
else:
    endDate = today

print(f"수집 범위: {startDate} ~ {endDate}")


def buildDateChunks(startDt, endDt, chunkDays=90):
    """
    startDt ~ endDt 범위를 chunkDays 단위 청크로 분할.
    반환: [(fromStr, toStr), ...] 형식의 리스트.
    """
    chunks = []
    current = startDt
    while current <= endDt:
        chunkEnd = min(current + timedelta(days=chunkDays - 1), endDt)
        chunks.append((current.strftime('%Y%m%d'), chunkEnd.strftime('%Y%m%d')))
        current = chunkEnd + timedelta(days=1)
    return chunks


dateChunks = buildDateChunks(startDate, endDate, DAYS_PER_CHUNK)
print(f"날짜 청크: {len(dateChunks)}개 | 청크당 {DAYS_PER_CHUNK}일")

# ==============================================================
# STEP 4 - DB 연결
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

# ==============================================================
# STEP 5 - 활성 종목 로드
# ==============================================================
try:
    cur = dbConn.cursor()
    cur.execute("SELECT ticker FROM ticker_master WHERE is_active = 1 ORDER BY ticker")
    rows = cur.fetchall()
    cur.close()
    targetTickers = [str(r[0]).zfill(6) for r in rows]
    totalCount = len(targetTickers)
    print(f"활성 종목: {totalCount}개")
except Exception as e:
    print(f"종목 로드 실패: {e}")
    dbConn.close()
    sys.exit(1)

# ==============================================================
# STEP 6 - 체크포인트 로드 (--resume 시)
# ==============================================================
def saveCheckpoint(tickerIdx, chunkIdx):
    """
    현재 진행 위치(종목 인덱스, 청크 인덱스)를 파일에 저장.
    중단 후 재개 시 사용.
    """
    data = {"ticker_idx": tickerIdx, "chunk_idx": chunkIdx,
            "saved_at": datetime.now().isoformat()}
    with open(CHECKPOINT_FILE, 'w', encoding='utf-8') as f:
        json.dump(data, f)


def loadCheckpoint():
    """
    체크포인트 파일 로드. 없으면 (0, 0) 반환.
    """
    if not os.path.exists(CHECKPOINT_FILE):
        return 0, 0
    try:
        with open(CHECKPOINT_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        print(f"체크포인트 로드: ticker_idx={data['ticker_idx']}, "
              f"chunk_idx={data['chunk_idx']} ({data.get('saved_at','')})")
        return data.get('ticker_idx', 0), data.get('chunk_idx', 0)
    except Exception as e:
        print(f"체크포인트 로드 실패 ({e}): 처음부터 시작")
        return 0, 0


startTickerIdx = 0
startChunkIdx  = 0
if cliArgs.resume:
    startTickerIdx, startChunkIdx = loadCheckpoint()

# ==============================================================
# STEP 7 - KIS API 호출 함수 정의
# ==============================================================
def fetchInvestorTrading(ticker, fromDate, toDate):
    """
    FHKST01010900 호출 → 해당 기간 투자자 매매동향 튜플 리스트 반환.
    거래량 0 (휴장일) 행은 제외.
    """
    url = f"{urlBase}/uapi/domestic-stock/v1/quotations/inquire-investor"
    headers = {
        "content-type":  "application/json; charset=utf-8",
        "authorization": f"Bearer {kisToken}",
        "appkey":        kisAppKey,
        "appsecret":     kisAppSecret,
        "tr_id":         "FHKST01010900",
        "custtype":      "P"
    }
    params = {
        "FID_COND_MRKT_DIV_CODE": "J",
        "FID_INPUT_ISCD":         ticker,
        "FID_FROM_DATE":          fromDate,
        "FID_TO_DATE":            toDate,
        "FID_PERIOD_DIV_CODE":    "D",
    }
    result = []
    try:
        resp = retryGet(url, headers, params, maxRetry=MAX_RETRY)
        data = resp.json()
        if data.get("rt_cd") != "0":
            print(f"  [{ticker}] API 오류 rt_cd={data.get('rt_cd')} msg={data.get('msg1','')}")
            return result
        for row in data.get("output", []):
            baseDate = str(row.get("stck_bsop_date", ""))
            if len(baseDate) != 8:
                continue
            psnBuyVol = int(row.get("prsn_shnu_vol",      0) or 0)
            frnBuyVol = int(row.get("frgn_shnu_vol",      0) or 0)
            orgBuyVol = int(row.get("orgn_shnu_vol",      0) or 0)
            acmlVol   = psnBuyVol + frnBuyVol + orgBuyVol
            if acmlVol == 0:
                continue
            acmlAmt = (int(row.get("prsn_shnu_tr_pbmn", 0) or 0)
                     + int(row.get("frgn_shnu_tr_pbmn", 0) or 0)
                     + int(row.get("orgn_shnu_tr_pbmn", 0) or 0))
            result.append((
                baseDate,
                ticker,
                int(row.get("orgn_ntby_tr_pbmn", 0) or 0),  # inst_net_amt
                int(row.get("orgn_ntby_qty",      0) or 0),  # inst_net_vol
                int(row.get("prsn_ntby_tr_pbmn", 0) or 0),  # indv_net_amt
                int(row.get("prsn_ntby_qty",      0) or 0),  # indv_net_vol
                int(row.get("frgn_ntby_tr_pbmn", 0) or 0),  # frgn_net_amt
                int(row.get("frgn_ntby_qty",      0) or 0),  # frgn_net_vol
                acmlVol,
                acmlAmt,
            ))
    except Exception as e:
        print(f"  [{ticker}] API 오류: {e}")
    return result


def bulkUpsert(dbConn, buffer):
    """
    buffer를 tb_investor_trading에 executemany UPSERT.
    성공 True, 실패 False.
    """
    if not buffer:
        return True
    try:
        cur = dbConn.cursor()
        cur.executemany(UPSERT_SQL, buffer)
        dbConn.commit()
        cur.close()
        return True
    except Exception as e:
        print(f"  [UPSERT 오류] {e}")
        dbConn.rollback()
        return False


# ==============================================================
# STEP 8 - 백필 실행
# ==============================================================
totalApiCalls   = 0
totalRowsUpsert = 0
failCount       = 0
buffer          = []

print(f"\n[백필] {totalCount}개 종목 × {len(dateChunks)}개 청크 = "
      f"최대 {totalCount * len(dateChunks)}회 호출 예정")
print(f"시작 위치: 종목[{startTickerIdx}], 청크[{startChunkIdx}]")
print("-" * 50)

startTime = datetime.now()

for i in range(startTickerIdx, len(targetTickers)):
    ticker = targetTickers[i]
    chunkStart = startChunkIdx if i == startTickerIdx else 0

    for j in range(chunkStart, len(dateChunks)):
        fromDate, toDate = dateChunks[j]
        try:
            rows = fetchInvestorTrading(ticker, fromDate, toDate)
            totalApiCalls += 1
            time.sleep(KIS_SLEEP)

            for k in range(0, len(rows)):
                buffer.append(rows[k])
            totalRowsUpsert += len(rows)

            if len(buffer) >= CHUNK_SIZE:
                bulkUpsert(dbConn, buffer)
                buffer = []

        except Exception as e:
            failCount += 1
            print(f"  [{ticker}][{fromDate}~{toDate}] 오류: {e}")

        # 100 API 호출마다 체크포인트 저장 및 진행 출력
        if totalApiCalls % 100 == 0:
            saveCheckpoint(i, j)
            elapsed = (datetime.now() - startTime).seconds
            print(f"  진행: 종목[{i+1}/{totalCount}] {ticker} | "
                  f"호출:{totalApiCalls} 행:{totalRowsUpsert} "
                  f"실패:{failCount} 경과:{elapsed}s")

    # 종목 완료 시 체크포인트 갱신 (다음 종목으로)
    saveCheckpoint(i + 1, 0)

# 잔여 버퍼 UPSERT
if buffer:
    bulkUpsert(dbConn, buffer)

# ==============================================================
# STEP 9 - 완료 처리
# ==============================================================
dbConn.close()
completedAt = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
elapsed     = (datetime.now() - startTime).seconds

# 체크포인트 삭제 (정상 완료)
if os.path.exists(CHECKPOINT_FILE):
    os.remove(CHECKPOINT_FILE)
    print("체크포인트 파일 삭제 (정상 완료)")

msg = (
    f"✅ <b>[백필] KIS 투자자 매매동향 완료</b>\n"
    f"범위: {startDate} ~ {endDate}\n"
    f"종목: {totalCount}개 | 청크: {len(dateChunks)}개\n"
    f"API 호출: {totalApiCalls}회 | 적재 행: {totalRowsUpsert}건\n"
    f"실패: {failCount} | 소요: {elapsed}초\n"
    f"완료: {completedAt}"
)
sendTelegram(teleToken, teleChatId, msg)

print("-" * 50)
print(f"[백필] 완료: {completedAt}")
print(f"  수집 범위 : {startDate} ~ {endDate}")
print(f"  API 호출  : {totalApiCalls}회")
print(f"  적재 행수 : {totalRowsUpsert}건")
print(f"  실패      : {failCount}건")
print(f"  소요 시간 : {elapsed}초")
print("=" * 50)
