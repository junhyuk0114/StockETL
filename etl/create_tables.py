# -*- coding: utf-8 -*-
"""
StockETL DB 테이블 생성 스크립트
최초 1회 실행하여 tb_investor_trading, tb_supply_demand_feature 테이블을 생성합니다.
실행: python3 create_tables.py
"""
import os
import sys
import pymysql

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'kis_api'))
from kis_common import ENV_PATH, loadEnvFile

# ==============================================================
# STEP 1 - 설정 로드
# ==============================================================
envVars = loadEnvFile(ENV_PATH)
dbHost  = envVars.get('DB_HOST', '')
dbPort  = int(envVars.get('DB_PORT', 3306))
dbUser  = envVars.get('DB_USER', '')
dbPass  = envVars.get('DB_PASS', '')
dbName  = envVars.get('DB_NAME', '')

# ==============================================================
# STEP 2 - DDL 정의
# ==============================================================
DDL_INVESTOR_TRADING = """
CREATE TABLE IF NOT EXISTS tb_investor_trading (
    base_date       CHAR(8)     NOT NULL COMMENT '기준일자 (YYYYMMDD)',
    ticker          CHAR(6)     NOT NULL COMMENT '종목 단축코드',

    inst_net_amt    BIGINT      NOT NULL DEFAULT 0 COMMENT '기관 순매수 금액 (원, 음수=순매도)',
    inst_net_vol    BIGINT      NOT NULL DEFAULT 0 COMMENT '기관 순매수 수량 (주)',

    indv_net_amt    BIGINT      NOT NULL DEFAULT 0 COMMENT '개인 순매수 금액 (원)',
    indv_net_vol    BIGINT      NOT NULL DEFAULT 0 COMMENT '개인 순매수 수량 (주)',

    frgn_net_amt    BIGINT      NOT NULL DEFAULT 0 COMMENT '외인 순매수 금액 (원)',
    frgn_net_vol    BIGINT      NOT NULL DEFAULT 0 COMMENT '외인 순매수 수량 (주)',

    acml_vol        BIGINT      NOT NULL DEFAULT 0 COMMENT '당일 누적 거래량',
    acml_tr_pbmn    BIGINT      NOT NULL DEFAULT 0 COMMENT '당일 누적 거래대금 (원)',

    created_at      DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP
                                ON UPDATE CURRENT_TIMESTAMP,

    PRIMARY KEY (base_date, ticker),
    INDEX idx_ticker_date (ticker, base_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
  COMMENT='투자자별 일별 순매수 매매동향 (KIS API FHKST01010400)'
"""

DDL_SUPPLY_DEMAND_FEATURE = """
CREATE TABLE IF NOT EXISTS tb_supply_demand_feature (
    base_date           CHAR(8)         NOT NULL COMMENT '기준일자 (YYYYMMDD)',
    ticker              CHAR(6)         NOT NULL COMMENT '종목 단축코드',

    inst_strength       DECIMAL(10,6)   COMMENT '기관 수급 강도 (순매수/총거래대금)',
    indv_strength       DECIMAL(10,6)   COMMENT '개인 수급 강도',
    frgn_strength       DECIMAL(10,6)   COMMENT '외인 수급 강도',
    divergence_score    DECIMAL(10,6)   COMMENT '기관강도 - 개인강도',

    inst_net_5d         BIGINT          COMMENT '기관 5영업일 누적 순매수 금액',
    inst_net_20d        BIGINT          COMMENT '기관 20영업일 누적 순매수 금액',
    indv_net_5d         BIGINT          COMMENT '개인 5영업일 누적 순매수 금액',
    indv_net_20d        BIGINT          COMMENT '개인 20영업일 누적 순매수 금액',
    frgn_net_5d         BIGINT          COMMENT '외인 5영업일 누적 순매수 금액',
    frgn_net_20d        BIGINT          COMMENT '외인 20영업일 누적 순매수 금액',

    rolling_corr_20d    DECIMAL(8,5)    COMMENT '기관/개인 순매수 20일 Pearson 상관계수',

    inst_ma5_net        BIGINT          COMMENT '기관 순매수 5일 이동평균',
    inst_ma20_net       BIGINT          COMMENT '기관 순매수 20일 이동평균',
    indv_ma5_net        BIGINT          COMMENT '개인 순매수 5일 이동평균',
    indv_ma20_net       BIGINT          COMMENT '개인 순매수 20일 이동평균',

    inst_cross_signal   TINYINT         DEFAULT 0 COMMENT '기관 MA 교차: +1=골든, -1=데드, 0=없음',
    indv_cross_signal   TINYINT         DEFAULT 0 COMMENT '개인 MA 교차: +1=골든, -1=데드, 0=없음',

    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP
                                        ON UPDATE CURRENT_TIMESTAMP,

    PRIMARY KEY (base_date, ticker),
    INDEX idx_ticker_date (ticker, base_date),
    INDEX idx_divergence  (base_date, divergence_score)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
  COMMENT='수급 분석 파생 피처 (Rolling, 강도 지표, 교차 신호)'
"""

# ==============================================================
# STEP 3 - 테이블 생성
# ==============================================================
try:
    conn = pymysql.connect(
        host=dbHost, port=dbPort, user=dbUser,
        password=dbPass, database=dbName, charset='utf8mb4'
    )
    print(f"DB 연결 성공: {dbHost}:{dbPort}/{dbName}")

    cur = conn.cursor()

    cur.execute(DDL_INVESTOR_TRADING)
    conn.commit()
    print("tb_investor_trading 테이블 생성(또는 이미 존재) 완료")

    cur.execute(DDL_SUPPLY_DEMAND_FEATURE)
    conn.commit()
    print("tb_supply_demand_feature 테이블 생성(또는 이미 존재) 완료")

    cur.close()
    conn.close()
    print("\n모든 테이블 생성 완료.")

except Exception as e:
    print(f"테이블 생성 실패: {e}")
    sys.exit(1)
