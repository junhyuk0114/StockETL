import os, sys
sys.path.insert(0, 'kis_api')
from kis_common import loadEnvFile, ENV_PATH

env = loadEnvFile(ENV_PATH)
os.environ['KRX_ID'] = env.get('KRX_ID', '')
os.environ['KRX_PW'] = env.get('KRX_PW', '')

from pykrx import stock

print("=== KRX 로그인 및 2024년 데이터 테스트 ===")
print()

# 1) 삼성전자 2024-01-02 투자자별 거래량 테스트
print("[테스트1] 005930 삼성전자 2024-01-02 투자자별 거래량")
df = stock.get_market_trading_volume_by_date('20240102', '20240102', '005930')
print(df)
print()

# 2) 투자자별 거래대금 테스트
print("[테스트2] 005930 삼성전자 2024-01-02 투자자별 거래대금")
df2 = stock.get_market_trading_value_by_date('20240102', '20240102', '005930')
print(df2)
print()

# 3) 전체 종목 투자자별 순매수 (KOSPI, 하루치)
print("[테스트3] KOSPI 전체종목 2024-01-02 기관 순매수")
df3 = stock.get_market_net_purchases_of_equities_by_ticker('20240102', '20240102', 'KOSPI', '기관합계')
print(f"  종목수: {len(df3)}개")
print(df3.head(5))
