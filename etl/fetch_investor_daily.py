# -*- coding: utf-8 -*-
"""
KIS API 투자자별 매매동향 일별 수집 스크립트
크론탭: 30 17 * * 1-5  (평일 17:30 KST, 장 마감 2시간 후)

TR: FHKST01010400 (주식 투자자별 매매동향 기간별)
테스트: python3 fetch_investor_daily.py --test
특정날짜 재수집: python3 fetch_investor_daily.py --date 20260614
"""
import os
import sys
import time
import argparse
import pymysql
from datetime import datetime

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'kis_api'))
from kis_common import (
    ENV_PATH, SECRET_PATH, TOKEN_CACHE_PATH,
    loadEnvFile, loadSecretFile, getKisToken, isMarketHolidayKis,
    retryGet, sendTelegram
)

BASE_DIR   = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KIS_SLEEP  = 0.07   # 초당 ~14건 (KIS 초당 20건 제한 대응)
MAX_RETRY  = 7
CHUNK_SIZE = 500    # bulk UPSERT 단위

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
parser = argparse.ArgumentParser(description="KIS 투자자 매매동향 일별 수집")
parser.add_argument('--test', action='store_true',
                    help='테스트 모드: 휴장일 체크 건너뜀')
parser.add_argument('--date', type=str, default=None,
                    help='수집 날짜 YYYYMMDD (미지정 시 오늘)')
parser.add_argument('--dry-run', action='store_true',
                    help='API 파싱만 확인, DB 적재 없음')
cliArgs = parser.parse_args()
TEST_MODE = cliArgs.test
DRY_RUN   = cliArgs.dry_run

# ==============================================================
# STEP 1 - 설정 파일 로드
# ==============================================================
os.chdir(BASE_DIR)
modeLabel = "[TEST]" if TEST_MODE else ""
print(f"{modeLabel}[수급수집] 실행 시각: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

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
# STEP 3 - 수집 대상 날짜 결정 및 휴장일 확인
# ==============================================================
if cliArgs.date:
    targetDate = cliArgs.date
    print(f"수집 날짜 수동 지정: {targetDate}")
else:
    targetDate = datetime.now().strftime('%Y%m%d')
    print(f"수집 날짜: {targetDate} (오늘)")

if not TEST_MODE:
    isHoliday = isMarketHolidayKis(urlBase, kisToken, kisAppKey, kisAppSecret, targetDate)
    if isHoliday:
        print("휴장일입니다. 종료.")
        sys.exit(0)
    print("개장일 확인. 계속 진행합니다.")
else:
    print("테스트 모드: 휴장일 확인 건너뜀")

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
    print(f"활성 종목: {totalCount}개 | 첫 5개: {targetTickers[:5]}")
except Exception as e:
    print(f"종목 로드 실패: {e}")
    dbConn.close()
    sys.exit(1)

# ==============================================================
# STEP 6 - KIS API 호출 함수 정의
# ==============================================================
def fetchInvestorTrading(ticker, fromDate, toDate):
    """
    KIS FHKST01010900 호출 → 종목별 투자자 매매동향 반환.
    응답 rt_cd != '0' 이거나 네트워크 오류면 빈 리스트 반환.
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
            return result
        for row in data.get("output", []):
            baseDate  = str(row.get("stck_bsop_date", ""))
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
    buffer(리스트)를 tb_investor_trading에 executemany로 UPSERT.
    성공 시 True, 실패 시 False 반환.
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
# STEP 7 - 전 종목 수집 및 DB UPSERT
# ==============================================================
successCount = skipCount = failCount = 0
buffer = []

print(f"\n[수급수집] {totalCount}개 종목 | 날짜: {targetDate}")
print("-" * 50)

for i in range(0, len(targetTickers)):
    ticker = targetTickers[i]

    if (i + 1) % 300 == 0:
        print(f"  진행: [{i+1}/{totalCount}] {ticker} | "
              f"성공:{successCount} 스킵:{skipCount} 실패:{failCount}")

    try:
        rows = fetchInvestorTrading(ticker, targetDate, targetDate)
        time.sleep(KIS_SLEEP)

        if not rows:
            skipCount += 1
        else:
            if not DRY_RUN:
                for j in range(0, len(rows)):
                    buffer.append(rows[j])
                if len(buffer) >= CHUNK_SIZE:
                    bulkUpsert(dbConn, buffer)
                    buffer = []
            successCount += 1

    except Exception as e:
        failCount += 1
        if failCount <= 5:
            print(f"  [{ticker}] 오류: {e}")

# 잔여 버퍼 UPSERT
if buffer and not DRY_RUN:
    bulkUpsert(dbConn, buffer)

print("-" * 50)
print(f"완료 - 성공:{successCount} / 스킵(거래없음):{skipCount} / 실패:{failCount}")

# ==============================================================
# STEP 8 - DB 정리 및 텔레그램 알림
# ==============================================================
dbConn.close()
completedAt = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
testTag  = " [TEST]"    if TEST_MODE else ""
dryTag   = " [DRY-RUN]" if DRY_RUN   else ""

msg = (
    f"📈 <b>[수급수집{testTag}{dryTag}] KIS 완료</b>\n"
    f"날짜: {targetDate}\n"
    f"성공: {successCount} / 전체: {totalCount}\n"
    f"스킵(거래없음): {skipCount} | 실패: {failCount}\n"
    f"완료: {completedAt}"
)
sendTelegram(teleToken, teleChatId, msg)

print("=" * 50)
print(f"[수급수집] 완료: {completedAt}")
print(f"  날짜  : {targetDate}")
print(f"  성공  : {successCount}/{totalCount}건")
print(f"  실패  : {failCount}건")
print("=" * 50)
