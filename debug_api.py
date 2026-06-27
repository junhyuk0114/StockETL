import sys, json
sys.path.insert(0, 'kis_api')
from kis_common import ENV_PATH, SECRET_PATH, TOKEN_CACHE_PATH, loadEnvFile, loadSecretFile, getKisToken, retryGet

env = loadEnvFile(ENV_PATH)
sec = loadSecretFile(SECRET_PATH)
token = getKisToken(sec['KIS_APPKEY'], sec['KIS_APPSECRET'], sec['URL_BASE'], TOKEN_CACHE_PATH)

url = sec['URL_BASE'] + '/uapi/domestic-stock/v1/quotations/inquire-investor'

base = {
    'FID_COND_MRKT_DIV_CODE': 'J',
    'FID_INPUT_ISCD': '005930',
    'FID_FROM_DATE': '20240901',   # 과거 날짜로 테스트
    'FID_TO_DATE':   '20241130',
}

candidates = [
    # (TR_ID, 추가파라미터, 설명)
    ('FHKST01010400', {},                                          '기본 4개만'),
    ('FHKST01010400', {'FID_PERIOD_DIV_CODE': 'D'},               '+PeriodDiv=D'),
    ('FHKST01010400', {'FID_PERIOD_DIV_CODE': 'D',
                       'FID_ORG_ADJ_PRC': '0'},                   '+PeriodDiv=D +OrgAdj=0'),
    ('FHKST01010400', {'FID_PERIOD_DIV_CODE': 'D',
                       'FID_ORG_ADJ_PRC': '1'},                   '+PeriodDiv=D +OrgAdj=1'),
    ('FHKST01010900', {},                                          'TR9010 기본'),
    ('FHKST01010900', {'FID_PERIOD_DIV_CODE': 'D'},               'TR9010 +PeriodDiv=D'),
]

for tr_id, extra, label in candidates:
    params = {**base, **extra}
    headers = {
        'content-type': 'application/json; charset=utf-8',
        'authorization': f'Bearer {token}',
        'appkey': sec['KIS_APPKEY'],
        'appsecret': sec['KIS_APPSECRET'],
        'tr_id': tr_id,
        'custtype': 'P'
    }
    try:
        resp = retryGet(url, headers, params, maxRetry=1)
        data = resp.json()
        rt       = data.get('rt_cd')
        out1     = data.get('output',  [])
        out2     = data.get('output2', [])
        min_date = min((r.get('stck_bsop_date','') for r in (out2 or out1)), default='-')
        max_date = max((r.get('stck_bsop_date','') for r in (out2 or out1)), default='-')

        print(f"\n[{tr_id}] {label}")
        print(f"  rt_cd={rt}  msg={data.get('msg1','')}")
        print(f"  output={len(out1)}건  output2={len(out2)}건")
        print(f"  날짜범위: {min_date} ~ {max_date}")
        if out2:
            print(f"  output2[0] 키: {list(out2[0].keys())}")
    except Exception as e:
        print(f"[{tr_id}] {label} → 예외: {e}")
