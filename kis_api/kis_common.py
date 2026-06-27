# -*- coding: utf-8 -*-
"""
KIS API 공통 유틸리티
- loadEnvFile / loadSecretFile
- retryGet              : 네트워크 오류 시 최대 N회 재시도 (선형 백오프)
- getKisToken           : 캐시 우선, 만료 30분 전 자동 갱신
- isMarketHolidayKis    : True=휴장, False=개장 (chk-holiday 실패 시 현재가 API로 2차 검증)
- sendTelegram
"""
import os
import json
import time
import requests
from datetime import datetime, timedelta

BASE_DIR         = os.path.dirname(os.path.abspath(__file__))
ENV_PATH         = os.path.join(os.path.dirname(BASE_DIR), '.env')
SECRET_PATH      = os.path.join(os.path.dirname(BASE_DIR), 'secret.json')
TOKEN_CACHE_PATH = os.path.join(BASE_DIR, ".kis_token_cache.json")


def loadEnvFile(filePath):
    envVars = {}
    with open(filePath, 'r', encoding='utf-8') as f:
        lines = f.readlines()
    for line in lines:
        line = line.strip()
        if line and not line.startswith('#') and '=' in line:
            key, value = line.split('=', 1)
            envVars[key.strip()] = value.strip()
    return envVars


def loadSecretFile(filePath):
    with open(filePath, 'r', encoding='utf-8') as f:
        return json.load(f)


def retryGet(url, headers, params, maxRetry=7, sleepSec=2):
    """
    GET 요청 실패 시 최대 maxRetry회 재시도 (선형 백오프: 2s, 4s, 6s ...).
    - ConnectionError / Timeout / 429 → 재시도
    - 그 외 HTTPError (4xx/5xx 등)    → 즉시 raise
    """
    lastErr = None
    for attempt in range(maxRetry):
        try:
            resp = requests.get(url, headers=headers, params=params, timeout=10)
            if resp.status_code == 429:
                wait = sleepSec * (attempt + 2)
                print(f"  [retry {attempt+1}/{maxRetry}] Rate limit, {wait}s 대기")
                time.sleep(wait)
                lastErr = requests.exceptions.HTTPError("429 Too Many Requests")
                continue
            resp.raise_for_status()
            return resp
        except (requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
                requests.exceptions.ChunkedEncodingError) as e:
            lastErr = e
            if attempt < maxRetry - 1:
                wait = sleepSec * (attempt + 1)
                print(f"  [retry {attempt+1}/{maxRetry}] {type(e).__name__}, {wait}s 대기")
                time.sleep(wait)
        except requests.exceptions.HTTPError:
            raise
        except Exception as e:
            raise
    raise lastErr or RuntimeError("retryGet 최대 재시도 초과")


def getKisToken(appKey, appSecret, urlBase, cachePath=TOKEN_CACHE_PATH):
    """캐시 우선 사용, 만료 30분 전 자동 갱신. POST도 최대 7회 재시도."""
    if os.path.exists(cachePath):
        try:
            with open(cachePath, 'r', encoding='utf-8') as f:
                cache = json.load(f)
            expiresAt = datetime.fromisoformat(cache['expires_at'])
            if expiresAt > datetime.now() + timedelta(minutes=30):
                print(f"캐시 토큰 사용 (만료: {expiresAt.strftime('%Y-%m-%d %H:%M:%S')})")
                return cache['access_token']
        except Exception:
            pass

    headers = {"content-type": "application/json"}
    body = {
        "grant_type": "client_credentials",
        "appkey": appKey,
        "appsecret": appSecret
    }
    url = f"{urlBase}/oauth2/tokenP"

    lastErr = None
    for attempt in range(7):
        try:
            resp = requests.post(url, headers=headers, json=body, timeout=10)
            resp.raise_for_status()
            accessToken = resp.json()['access_token']
            expiresAt   = datetime.now() + timedelta(hours=23)
            with open(cachePath, 'w', encoding='utf-8') as f:
                json.dump({"access_token": accessToken,
                           "expires_at": expiresAt.isoformat()}, f)
            print(f"신규 KIS 토큰 발급 완료 (만료: {expiresAt.strftime('%Y-%m-%d %H:%M:%S')})")
            return accessToken
        except (requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as e:
            lastErr = e
            wait = 2 * (attempt + 1)
            if attempt < 6:
                print(f"  [retry {attempt+1}/7] 토큰 발급 네트워크 오류, {wait}s 대기")
                time.sleep(wait)
        except Exception as e:
            print(f"토큰 발급 실패: {e}")
            return None

    print(f"토큰 발급 최대 재시도 초과: {lastErr}")
    return None


def isMarketHolidayKis(urlBase, accessToken, appKey, appSecret, targetDate=None):
    """
    True=휴장, False=개장.
    - 토/일: API 호출 없이 즉시 True 반환 (KIS API가 주말 날짜에 500 반환)
    - 평일: chk-holiday API 조회 (500 포함 최대 7회 재시도)
            → 실패 시 현재가 API로 2차 검증 (응답 성공이면 개장, 실패면 휴장)
    """
    if targetDate is None:
        targetDate = datetime.now().strftime('%Y%m%d')

    dt = datetime.strptime(targetDate, '%Y%m%d')
    weekdayNames = ['월', '화', '수', '목', '금', '토', '일']
    if dt.weekday() >= 5:
        print(f"주말({weekdayNames[dt.weekday()]}): 휴장")
        return True

    url = f"{urlBase}/uapi/domestic-stock/v1/quotations/chk-holiday"
    headers = {
        "content-type": "application/json; charset=utf-8",
        "authorization": f"Bearer {accessToken}",
        "appkey": appKey,
        "appsecret": appSecret,
        "tr_id": "CTCA0903R",
        "custtype": "P"
    }
    params = {"BASS_DT": targetDate, "CTX_AREA_NK": "", "CTX_AREA_FK": ""}
    lastHolidayErr = None
    for attempt in range(5):
        try:
            res = requests.get(url, headers=headers, params=params, timeout=10)
            if res.status_code == 500:
                wait = 3 * (attempt + 1)
                print(f"  [휴장일 retry {attempt+1}/5] 500 Error, {wait}s 대기")
                time.sleep(wait)
                lastHolidayErr = f"500 Error (attempt {attempt+1})"
                continue
            res.raise_for_status()
            data = res.json()
            if "output" in data and len(data["output"]) > 0:
                isOpen = data["output"][0].get("opnd_yn")
                return False if isOpen == "Y" else True
            break
        except (requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as e:
            lastHolidayErr = e
            time.sleep(3 * (attempt + 1))
        except Exception as e:
            lastHolidayErr = e
            break
    print(f"휴장일 API 오류 ({lastHolidayErr}): 현재가 API로 2차 검증 시도")

    try:
        priceUrl = f"{urlBase}/uapi/domestic-stock/v1/quotations/inquire-price"
        priceHeaders = {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {accessToken}",
            "appkey": appKey,
            "appsecret": appSecret,
            "tr_id": "FHKST01010100",
            "custtype": "P"
        }
        priceParams = {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": "005930"}
        priceRes = retryGet(priceUrl, priceHeaders, priceParams, maxRetry=3, sleepSec=2)
        priceData = priceRes.json()
        if priceData.get("rt_cd") == "0":
            print("2차 검증 성공 (현재가 API 응답): 개장으로 처리")
            return False
        else:
            print(f"2차 검증 실패 (rt_cd={priceData.get('rt_cd')}): 휴장으로 처리")
            return True
    except Exception as e2:
        print(f"2차 검증 오류 ({e2}): 안전하게 휴장 처리")
        return True


def sendTelegram(token, chatId, message):
    """텔레그램 봇으로 메시지 전송."""
    try:
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        requests.post(url, data={"chat_id": chatId, "text": message,
                                 "parse_mode": "HTML"}, timeout=10)
    except Exception as e:
        print(f"텔레그램 전송 실패: {e}")
