#!/usr/bin/env python3
"""
Генератор синтетического портфеля ECL/МСФО9 на уровне приземления `ecl__stg`
(+ генерируемые источники `ecl__stg.r_coef_indv_reserves`, `r_migr_*`, `f_indv_signfcnt_migr`)
и полные сетки коэффициентов `r_coef_*` (пишутся в dbt/seeds как CSV).

Граница source — см. ASSUMPTIONS.md §1. Все метрики f_* и витрину считает dbt.

Запуск (внутри контейнера airflow, где есть psycopg2):
    docker compose run --rm airflow-scheduler \
        python /opt/airflow/data_gen/generate.py --scale dev

--scale dev   : ~2000 клиентов / ~2300 договоров (быстрый прогон)
--scale full  : ~300000 клиентов / ~350000 договоров (продакшн-масштаб)

Воспроизводимо: фиксированный --seed. Идемпотентно: DROP+CREATE+COPY (повторный прогон
не дублирует данные). Bulk-загрузка через COPY ... FROM STDIN.
"""
import argparse
import csv
import io
import os
import random
import datetime as dt
from pathlib import Path

import psycopg2

# ----------------------------------------------------------------------------
# Конфигурация
# ----------------------------------------------------------------------------
SEEDS_DIR = Path(__file__).resolve().parent.parent / "dbt" / "seeds"

REPORT_DATES = [dt.date(2025, 8, 31), dt.date(2025, 9, 30),
                dt.date(2025, 10, 31), dt.date(2025, 11, 30)]
ESTIMATION_MNTH = dt.date(2025, 7, 1)          # одна версия коэффициентов <= любой report_dt
DIM_EFFECTIVE_DT = dt.date(2025, 7, 15)        # «эффективная» дата измерений для SCD2 as-of
HIST_FROM = dt.date(2020, 1, 1)
HIST_TO = dt.date(9999, 12, 31)
DEP = 100                                       # единое подразделение (cli/deal/mrt)

# ключевые домены (должны совпадать с seeds-справочниками)
PRODUCT_LINK_IDS = {  # t_dea.dcl_id -> product_sgmnt_id (подмножество r_lnk_prdct_to_ecl_sgmnt)
    22376: 1, 22453: 1, 22397: 1, 22402: 1, 22482: 1, 22878: 1,   # сегмент 1 Стандарт
    22381: 2, 22459: 2, 22472: 2, 22886: 2, 22693: 2, 22392: 2,   # сегмент 2 Бизнес
    22455: 3, 22457: 3, 22474: 3, 22478: 3, 22890: 3, 22486: 3,   # сегмент 3 Фермер
    22387: 4, 22389: 4, 22394: 4, 22895: 4, 22496: 4,             # сегмент 4 Достар_Бизнес
    22461: 5, 22463: 5, 22894: 5, 22497: 5,                       # сегмент 5 Достар_Фермер
    22484: 6, 22493: 6, 22501: 6, 22893: 6,                       # сегмент 6 Достар_Стандарт
}
PRODUCT_IDS = list(PRODUCT_LINK_IDS.keys())
PRODUCT_CODE = {  # для f_init_ptf.prod_code (t_deacls_std)
    pid: f"{pid}" for pid in PRODUCT_IDS
}
BRANCH_LINK_IDS = [714, 720, 721, 722, 723, 724, 725, 726, 727, 728,
                   729, 730, 731, 732, 733, 955, 957]   # t_dea.bal_dep_id
PLEDGE_LINK_IDS = {  # l_mortgage.ens_id -> группа залога (подмножество r_lnk_pledge_to_ecl_group)
    649: 1,   # Автомобиль -> группа 1
    566: 6,   # Квартира -> группа 6 (недвижимость)
    664: 2,   # Групповая гарантия -> группа 2
    662: 5,   # ТМЦ -> группа 5
    182: 4,   # Скот -> группа 4
    546: 3,   # Вклады -> группа 3
    602: 8,   # Страховые полисы -> группа 8
}
PLEDGE_ENS_IDS = list(PLEDGE_LINK_IDS.keys())

FRAUD_CAUSE_PRM = 16777   # t_deaprm.dea_id для Z_018_RESTRUCT_CAUSE
FRAUD_DATE_PRM = 16778    # t_deaprm.dea_id для Z_018_RESTRUCT_dt
BOP_ACCEPTED = 1          # t_bop_stat_std.id для 'Принят к учету'


def biin(cli_id: int) -> str:
    return f"{800000000000 + cli_id}"[-12:]


# ----------------------------------------------------------------------------
# COPY helper
# ----------------------------------------------------------------------------
class Copier:
    def __init__(self, conn):
        self.conn = conn

    def copy(self, table, columns, rows):
        if not rows:
            return
        buf = io.StringIO()
        w = csv.writer(buf, delimiter=",", quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
        for r in rows:
            w.writerow(["" if v is None else v for v in r])
        buf.seek(0)
        col_list = ", ".join(f'"{c}"' for c in columns)
        with self.conn.cursor() as cur:
            cur.copy_expert(
                f'COPY {table} ({col_list}) FROM STDIN WITH (FORMAT CSV, DELIMITER \',\', NULL \'\')',
                buf,
            )
        self.conn.commit()


# ----------------------------------------------------------------------------
# DDL — ecl__stg (source-таблицы) + генерируемые ecl__stg источники
# ----------------------------------------------------------------------------
DDL = r"""
DROP TABLE IF EXISTS ecl__stg.g_cli CASCADE;
CREATE TABLE ecl__stg.g_cli (dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL,
  jurfl varchar(1) NOT NULL, pboyulfl varchar(1) NOT NULL, decease_date timestamp,
  load_dttm timestamp NOT NULL, PRIMARY KEY (dep_id, id));

DROP TABLE IF EXISTS ecl__stg.g_clihst CASCADE;
CREATE TABLE ecl__stg.g_clihst (dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL,
  fromdate timestamp NOT NULL, todate timestamp NOT NULL, taxcode varchar(60),
  PRIMARY KEY (dep_id, id, fromdate));

DROP TABLE IF EXISTS ecl__stg.g_cliaffbnk CASCADE;
CREATE TABLE ecl__stg.g_cliaffbnk (id numeric(10) NOT NULL, cli_dep_id numeric(10) NOT NULL,
  cli_id numeric(10), afftype varchar(240) NOT NULL, fromdate timestamp NOT NULL,
  todate timestamp, PRIMARY KEY (id));

DROP TABLE IF EXISTS ecl__stg.t_dea CASCADE;
CREATE TABLE ecl__stg.t_dea (dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL,
  dcl_id numeric(10) NOT NULL, cli_dep_id numeric(10), cli_id numeric(10),
  sdok numeric(18,2), fromdate timestamp, refer varchar(60), bal_dep_id numeric(10),
  load_dttm timestamp NOT NULL, PRIMARY KEY (dep_id, id));

DROP TABLE IF EXISTS ecl__stg.l_dea CASCADE;
CREATE TABLE ecl__stg.l_dea (dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL,
  todate timestamp, load_dttm timestamp NOT NULL, PRIMARY KEY (dep_id, id));

DROP TABLE IF EXISTS ecl__stg.t_ord CASCADE;
CREATE TABLE ecl__stg.t_ord (dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL,
  code varchar(60), PRIMARY KEY (dep_id, id));

DROP TABLE IF EXISTS ecl__stg.t_deacls_std CASCADE;
CREATE TABLE ecl__stg.t_deacls_std (id numeric(10) NOT NULL, id_hi numeric(10),
  code varchar(60) NOT NULL, longname varchar(2000) NOT NULL, PRIMARY KEY (id));

DROP TABLE IF EXISTS ecl__stg.c_dep_std CASCADE;
CREATE TABLE ecl__stg.c_dep_std (id numeric(10) NOT NULL, id_hi numeric(10),
  code varchar(60) NOT NULL, longname varchar(2000) NOT NULL, PRIMARY KEY (id));

DROP TABLE IF EXISTS ecl__stg.t_deaprm CASCADE;
CREATE TABLE ecl__stg.t_deaprm (dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL,
  dea_id numeric(10) NOT NULL, parvalue varchar(240), lparvalue varchar(4000),
  PRIMARY KEY (id, dep_id, dea_id));

DROP TABLE IF EXISTS ecl__stg.l_ensdsc_std CASCADE;
CREATE TABLE ecl__stg.l_ensdsc_std (id numeric(10) NOT NULL, code varchar(60) NOT NULL,
  longname varchar(2000) NOT NULL, PRIMARY KEY (id));

DROP TABLE IF EXISTS ecl__stg.l_mortgage CASCADE;
CREATE TABLE ecl__stg.l_mortgage (dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL,
  ens_id numeric(10) NOT NULL, mortg_cost numeric(18,2), market_cost numeric(18,2),
  cli_dep_id numeric(10), cli_id numeric(10), secondaryfl varchar(1) NOT NULL DEFAULT '0',
  pledgefl varchar(4) NOT NULL DEFAULT '1', load_dttm timestamp NOT NULL,
  PRIMARY KEY (dep_id, id));

DROP TABLE IF EXISTS ecl__stg.l_mrtdea CASCADE;
CREATE TABLE ecl__stg.l_mrtdea (dea_dep_id numeric(10) NOT NULL, dea_id numeric(10) NOT NULL,
  mrt_dep_id numeric(10) NOT NULL, mrt_id numeric(10) NOT NULL, cli_dep_id numeric(10),
  cli_id numeric(10), amount numeric(18,2) NOT NULL, val_id numeric(10) NOT NULL,
  dep_id numeric(10) NOT NULL, id numeric(10) NOT NULL, load_dttm timestamp NOT NULL,
  PRIMARY KEY (dep_id, id));

DROP TABLE IF EXISTS ecl__stg.t_procmem CASCADE;
CREATE TABLE ecl__stg.t_procmem (id numeric(10) NOT NULL, bop_id numeric(10) NOT NULL,
  nmem numeric(5) NOT NULL, nord numeric(5) NOT NULL, dep_id numeric(10) NOT NULL,
  ord_id numeric(10) NOT NULL, PRIMARY KEY (id, bop_id, nmem, nord));

DROP TABLE IF EXISTS ecl__stg.t_process CASCADE;
CREATE TABLE ecl__stg.t_process (id numeric(10) NOT NULL, bop_id numeric(10) NOT NULL,
  nstat numeric(5) NOT NULL, PRIMARY KEY (id));

DROP TABLE IF EXISTS ecl__stg.t_bop_stat_std CASCADE;
CREATE TABLE ecl__stg.t_bop_stat_std (id numeric(10) NOT NULL, nord numeric(5) NOT NULL,
  "name" varchar(240) NOT NULL, PRIMARY KEY (id, nord));

DROP TABLE IF EXISTS ecl__stg.bankruptcy CASCADE;
CREATE TABLE ecl__stg.bankruptcy (
  "UUID" varchar NOT NULL, "LAST_UPDATE" timestamp, "CLIENT_BIIN" varchar NOT NULL,
  PRIMARY KEY ("UUID"));

DROP TABLE IF EXISTS ecl__stg.extrajudicial_bankruptcy CASCADE;
CREATE TABLE ecl__stg.extrajudicial_bankruptcy (
  "INCOME_APP_NUMBER" varchar NOT NULL, "CLIENT_BIIN" varchar NOT NULL,
  "LAST_UPDATE" timestamp, "STATEMENT_STATUS_ID" int4,
  PRIMARY KEY ("INCOME_APP_NUMBER", "CLIENT_BIIN"));

DROP TABLE IF EXISTS ecl__stg.d_law_suits CASCADE;
CREATE TABLE ecl__stg.d_law_suits (id int8 NOT NULL, jr_date date, filing_date date,
  biin text, filing_claim date, loan_id text, PRIMARY KEY (id));

DROP TABLE IF EXISTS ecl__stg.r_lpr CASCADE;
CREATE TABLE ecl__stg.r_lpr (id varchar(12) NOT NULL, "name" varchar(60), PRIMARY KEY (id));

-- Приземлённые по report_dt таблицы (срез на дату)
DROP TABLE IF EXISTS ecl__stg.f_init_ptf CASCADE;
CREATE TABLE ecl__stg.f_init_ptf (report_dt date NOT NULL, bal_dep_id int4, bal_dep_name varchar(200),
  cli_dep_id int4, client_id int8, dep_id int4, dea_id int8, doc_no varchar(50) NOT NULL,
  refer_id varchar(50), prod_id int4, prod_code varchar(50), od numeric(23,2), od_pros numeric(23,2),
  od_sum numeric(23,2), "percent" numeric(23,2), percent_pros numeric(23,2), percent_sum numeric(23,2),
  od_write_off numeric(23,2), percent_write_off numeric(23,2), balance numeric(23,2), irr numeric(23,2),
  status int2, load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (report_dt, doc_no));
CREATE INDEX ix_fip_deal ON ecl__stg.f_init_ptf (report_dt, dea_id, dep_id);

DROP TABLE IF EXISTS ecl__stg.f_eff_rate CASCADE;
CREATE TABLE ecl__stg.f_eff_rate (report_dt date NOT NULL, dep_id int4 NOT NULL, dea_id int8 NOT NULL,
  prc_rat_eff numeric(10,4), load_dttm timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (report_dt, dea_id, dep_id));

DROP TABLE IF EXISTS ecl__stg.f_dpd_dflt_dt CASCADE;
CREATE TABLE ecl__stg.f_dpd_dflt_dt (report_dt date NOT NULL, deal_id int8 NOT NULL, deal_dep_id int4 NOT NULL,
  deal_no varchar(50), cli_id int8, cli_dep_id int4, days_past_due int4, start_dt date, dflt_dt date,
  close_dt date, dpd_calc_dt date, odw_update_dttm timestamptz, load_dttm timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (report_dt, deal_id, deal_dep_id));

DROP TABLE IF EXISTS ecl__stg.f_dpd_dflt_on_report_dt CASCADE;
CREATE TABLE ecl__stg.f_dpd_dflt_on_report_dt (report_dt date NOT NULL, deal_id int8 NOT NULL, deal_dep_id int4 NOT NULL,
  deal_no varchar(50), cli_id int8, cli_dep_id int4, days_past_due int4, start_dt date, close_dt date,
  odw_update_dttm timestamptz, load_dttm timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (report_dt, deal_id, deal_dep_id));

DROP TABLE IF EXISTS ecl__stg.f_dpd30plus_month CASCADE;
CREATE TABLE ecl__stg.f_dpd30plus_month (report_dt date NOT NULL, deal_id int8 NOT NULL, deal_dep_id int4 NOT NULL,
  deal_no varchar(50), report_month date NOT NULL, max_dpd int4, min_dpd int4,
  load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (report_dt, deal_id, deal_dep_id, report_month));

DROP TABLE IF EXISTS ecl__stg.f_bank_restr_dt CASCADE;
CREATE TABLE ecl__stg.f_bank_restr_dt (report_dt date NOT NULL, deal_id int8 NOT NULL, deal_dep_id int4 NOT NULL,
  deal_no varchar(50), refer_id varchar(50), metric_val date NOT NULL, load_dttm timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (report_dt, deal_id, deal_dep_id, metric_val));

-- Генерируемые источники в ecl__stg (зависят от портфеля)
DROP TABLE IF EXISTS ecl__stg.r_coef_indv_reserves CASCADE;
CREATE TABLE ecl__stg.r_coef_indv_reserves (report_dt date NOT NULL, deal_id int8 NOT NULL, deal_dep_id int4 NOT NULL,
  deal_no varchar(50), refer_id varchar(50), metric_val numeric(18,4), valid_from date, valid_to date,
  load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (report_dt, deal_id, deal_dep_id));

DROP TABLE IF EXISTS ecl__stg.r_migr_rfm_msb CASCADE;
CREATE TABLE ecl__stg.r_migr_rfm_msb (biin varchar(12) NOT NULL, rfm_def_dt date NOT NULL,
  load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (biin, rfm_def_dt));

DROP TABLE IF EXISTS ecl__stg.r_migr_mfo_restr CASCADE;
CREATE TABLE ecl__stg.r_migr_mfo_restr (refer_id varchar(50) NOT NULL, restr_dt date NOT NULL,
  reason_name text, arh int2, load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (refer_id, restr_dt));

DROP TABLE IF EXISTS ecl__stg.r_migr_mfo_init_pd CASCADE;
CREATE TABLE ecl__stg.r_migr_mfo_init_pd (report_dt date NOT NULL, recognition_date date, refer_id varchar(50) NOT NULL,
  fpd_lf numeric(18,6), fpd_12 numeric(18,6), load_dttm timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (report_dt, refer_id));

DROP TABLE IF EXISTS ecl__stg.r_migr_mfo_msbgo_loan CASCADE;
CREATE TABLE ecl__stg.r_migr_mfo_msbgo_loan (biin varchar(12) NOT NULL,
  load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (biin));

DROP TABLE IF EXISTS ecl__stg.r_migr_mfo_shareholder CASCADE;
CREATE TABLE ecl__stg.r_migr_mfo_shareholder (biin varchar(12) NOT NULL,
  load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (biin));

DROP TABLE IF EXISTS ecl__stg.r_migr_cdw_indv_signfcnt CASCADE;
CREATE TABLE ecl__stg.r_migr_cdw_indv_signfcnt (cli_tax_code varchar(50) NOT NULL, analytic_data text,
  fromdate date, load_dttm timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (cli_tax_code));

DROP TABLE IF EXISTS ecl__stg.f_indv_signfcnt_migr CASCADE;
CREATE TABLE ecl__stg.f_indv_signfcnt_migr (load_dttm timestamptz NOT NULL DEFAULT now(),
  biin varchar(12) NOT NULL DEFAULT '', metric_val date NOT NULL, calculated_from jsonb NOT NULL,
  PRIMARY KEY (biin));

-- Лимит индивидуальной значимости (масштабируется с sdok; читается f_indv_signfcnt.sql вместо литерала)
DROP TABLE IF EXISTS ecl__stg.r_signfcnt_limit CASCADE;
CREATE TABLE ecl__stg.r_signfcnt_limit (limit_amount numeric(18,2) NOT NULL,
  load_dttm timestamptz NOT NULL DEFAULT now());
"""


def add_months(d: dt.date, n: int) -> dt.date:
    m = d.month - 1 + n
    y = d.year + m // 12
    m = m % 12 + 1
    return dt.date(y, m, 1)


def month_start(d: dt.date) -> dt.date:
    return dt.date(d.year, d.month, 1)


# ----------------------------------------------------------------------------
# Сетки коэффициентов -> dbt/seeds/*.csv (полный декартов продукт ключей)
# ----------------------------------------------------------------------------
def write_coef_seeds():
    rng = random.Random(777)
    SEEDS_DIR.mkdir(parents=True, exist_ok=True)
    em = ESTIMATION_MNTH.isoformat()
    products = list(range(1, 7))
    branches = list(range(1, 4))
    buckets = list(range(1, 8))
    # КАЖДОЕ целое 4..100 (rem_duration сделки не обязательно кратно 4) — нулевой риск NULL-PD
    rds = list(range(4, 101))

    def pd_for(bucket):  # монотонно растёт по бакету
        return round(min(0.99, 0.01 + (bucket - 1) * 0.14 + rng.uniform(-0.01, 0.02)), 6)

    # r_coef_pd: estimation_mnth, product_id, branch_id, bucket, remaining_duration, metric_val, load_dttm
    with open(SEEDS_DIR / "r_coef_pd.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["estimation_mnth", "product_id", "branch_id", "bucket", "remaining_duration", "metric_val", "load_dttm"])
        for p in products:
            for b in branches:
                for bk in buckets:
                    for rd in rds:
                        val = round(min(0.999, pd_for(bk) * (1 + rd / 400.0)), 6)
                        w.writerow([em, p, b, bk, rd, val, em])

    # r_coef_pd_macro: estimation_mnth, product_id, bucket, remaining_duration, metric_val
    with open(SEEDS_DIR / "r_coef_pd_macro.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["estimation_mnth", "product_id", "bucket", "remaining_duration", "metric_val", "load_dttm"])
        for p in products:
            for bk in buckets:
                for rd in rds:
                    w.writerow([em, p, bk, rd, round(rng.uniform(0.9, 1.15), 6), em])

    # r_coef_ead_ttd: ОДНА строка на (product_id, bucket) — f_ead джойнит без ttd,
    # поэтому ttd должен однозначно определяться парой (product, bucket), иначе дубли в f_ead.
    with open(SEEDS_DIR / "r_coef_ead_ttd.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["estimation_mnth", "product_id", "bucket", "ttd", "metric_val", "load_dttm"])
        for p in products:
            for bk in buckets:
                ttd = 6 + bk * 6   # time-to-default (мес) растёт по бакету
                w.writerow([em, p, bk, ttd, round(rng.uniform(0.6, 1.0), 6), em])

    # r_coef_lgd: estimation_mnth, pledge_group_id, remaining_duration(=months_in_default 0..120), metric_val
    with open(SEEDS_DIR / "r_coef_lgd.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["estimation_mnth", "pledge_group_id", "remaining_duration", "metric_val", "load_dttm"])
        for pg in list(range(1, 10)) + [999]:
            base = {1: 35, 2: 60, 3: 10, 4: 45, 5: 55, 6: 30, 7: 25, 8: 70, 9: 90, 999: 90}[pg]
            for md in range(0, 121):
                val = min(100.0, base + md * 0.4)     # растёт с месяцами в дефолте, %
                w.writerow([em, pg, md, round(val, 6), em])

    print(f"  seeds r_coef_* записаны в {SEEDS_DIR}")


# ----------------------------------------------------------------------------
# Основная генерация портфеля
# ----------------------------------------------------------------------------
def generate(conn, scale: str, seed: int):
    rng = random.Random(seed)
    if scale == "full":
        n_clients, n_deals = 300_000, 350_000
        # Калибровка full под целевые потолки (см. AGENT_NOTES):
        #   сумма портфеля <= 400 млрд, сумма резервов <= 30 млрд (покрытие ~7.5%).
        # sdok_* задаёт величину портфеля; risk_thr — долю рисковых профилей (=> покрытие).
        sdok_lo, sdok_hi = 12_600, 3_360_000
        risk_thr = (0.77, 0.84, 0.895, 0.965)   # пороги healthy/light/sicr/npl(/cured)
    else:
        n_clients, n_deals = 2_000, 2_300
        sdok_lo, sdok_hi = 300_000, 80_000_000
        risk_thr = (0.62, 0.72, 0.85, 0.95)
    # Пороги значимости масштабируются с sdok (dev: 50M/60M как в оригинале).
    signfcnt_limit = round(0.625 * sdok_hi, 2)   # лимит индив. значимости (dbt f_indv_signfcnt)
    large_exposure = round(0.75 * sdok_hi, 2)    # порог «крупной» мигрированной экспозиции (fis_migr)

    print(f"[*] DDL ecl__stg / генерируемые ecl__stg ...")
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()
    cp = Copier(conn)

    dim_eff = DIM_EFFECTIVE_DT.isoformat()

    # ---- статические справочники-классификаторы ----
    cp.copy("ecl__stg.t_bop_stat_std", ["id", "nord", "name"],
            [[BOP_ACCEPTED, 1, "Принят к учету"], [2, 1, "Отклонен"]])
    cp.copy("ecl__stg.t_deacls_std", ["id", "id_hi", "code", "longname"],
            [[pid, None, PRODUCT_CODE[pid], f"Продукт {pid}"] for pid in PRODUCT_IDS])
    cp.copy("ecl__stg.c_dep_std", ["id", "id_hi", "code", "longname"],
            [[b, None, str(b), f"Филиал {b}"] for b in BRANCH_LINK_IDS] + [[DEP, None, str(DEP), "Головной"]])
    cp.copy("ecl__stg.l_ensdsc_std", ["id", "code", "longname"],
            [[e, str(e), f"Обеспечение {e}"] for e in PLEDGE_ENS_IDS])
    cp.copy("ecl__stg.r_lpr", ["id", "name"], [["1", "KMF"]])

    # ---- клиенты ----
    print(f"[*] клиенты: {n_clients}")
    g_cli, g_clihst = [], []
    for cid in range(1, n_clients + 1):
        jurfl = "1" if rng.random() < 0.15 else "0"      # ~15% юрлиц
        g_cli.append([DEP, cid, jurfl, "0", None, dim_eff])
        g_clihst.append([DEP, cid, HIST_FROM.isoformat(), HIST_TO.isoformat(), biin(cid)])
        if len(g_cli) >= 50000:
            cp.copy("ecl__stg.g_cli", ["dep_id", "id", "jurfl", "pboyulfl", "decease_date", "load_dttm"], g_cli)
            cp.copy("ecl__stg.g_clihst", ["dep_id", "id", "fromdate", "todate", "taxcode"], g_clihst)
            g_cli, g_clihst = [], []
    cp.copy("ecl__stg.g_cli", ["dep_id", "id", "jurfl", "pboyulfl", "decease_date", "load_dttm"], g_cli)
    cp.copy("ecl__stg.g_clihst", ["dep_id", "id", "fromdate", "todate", "taxcode"], g_clihst)

    # ---- договоры (профили риска) ----
    # profile: 0 healthy, 1 light(1-30), 2 sicr(31-90), 3 npl(91+), 4 cured
    print(f"[*] договоры: {n_deals}")
    DEAL_BASE = 10_000_000
    deals = []  # (deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer)
    for k in range(n_deals):
        deal_id = DEAL_BASE + k
        cli_id = rng.randint(1, n_clients)
        product_id = rng.choice(PRODUCT_IDS)
        branch_id = rng.choice(BRANCH_LINK_IDS)
        r = rng.random()
        if r < risk_thr[0]:
            profile, base_dpd = 0, 0
        elif r < risk_thr[1]:
            profile, base_dpd = 1, rng.randint(1, 30)
        elif r < risk_thr[2]:
            profile, base_dpd = 2, rng.randint(31, 90)
        elif r < risk_thr[3]:
            profile, base_dpd = 3, rng.randint(91, 400)
        else:
            profile, base_dpd = 4, rng.randint(91, 200)   # был дефолт, оздоравливается
        sdok = round(rng.uniform(sdok_lo, sdok_hi), 2)
        # срок графика: от 1 до 8 лет вперёд от первого среза
        sched_end = add_months(REPORT_DATES[0], rng.randint(3, 96))
        refer = f"R{deal_id}"
        deals.append((deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer))

    # t_dea / l_dea / t_ord
    t_dea, l_dea, t_ord = [], [], []
    for (deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer) in deals:
        deal_no = f"D{deal_id}"
        t_dea.append([DEP, deal_id, product_id, DEP, cli_id, sdok,
                      add_months(REPORT_DATES[0], -rng.randint(1, 36)).isoformat(), refer, branch_id, dim_eff])
        l_dea.append([DEP, deal_id, sched_end.isoformat(), dim_eff])
        t_ord.append([DEP, deal_id, deal_no])
        if len(t_dea) >= 50000:
            cp.copy("ecl__stg.t_dea", ["dep_id", "id", "dcl_id", "cli_dep_id", "cli_id", "sdok", "fromdate", "refer", "bal_dep_id", "load_dttm"], t_dea)
            cp.copy("ecl__stg.l_dea", ["dep_id", "id", "todate", "load_dttm"], l_dea)
            cp.copy("ecl__stg.t_ord", ["dep_id", "id", "code"], t_ord)
            t_dea, l_dea, t_ord = [], [], []
    cp.copy("ecl__stg.t_dea", ["dep_id", "id", "dcl_id", "cli_dep_id", "cli_id", "sdok", "fromdate", "refer", "bal_dep_id", "load_dttm"], t_dea)
    cp.copy("ecl__stg.l_dea", ["dep_id", "id", "todate", "load_dttm"], l_dea)
    cp.copy("ecl__stg.t_ord", ["dep_id", "id", "code"], t_ord)

    # ---- залоги: ~55% договоров, у части несколько ----
    print("[*] залоги")
    l_mortgage, l_mrtdea, t_procmem, t_process = [], [], [], []
    mrt_seq = 0
    for (deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer) in deals:
        if rng.random() < 0.45:
            continue
        n_pl = 1 if rng.random() < 0.8 else 2
        for _ in range(n_pl):
            mrt_seq += 1
            mrt_id = 50_000_000 + mrt_seq
            ens_id = rng.choice(PLEDGE_ENS_IDS)
            market = round(sdok * rng.uniform(0.5, 1.8), 2)
            mortg = round(market * rng.uniform(0.8, 1.0), 2)
            l_mortgage.append([DEP, mrt_id, ens_id, mortg, market, DEP, cli_id, "0", "1", dim_eff])
            l_mrtdea.append([DEP, deal_id, DEP, mrt_id, DEP, cli_id, round(market * rng.uniform(0.4, 1.0), 2),
                             1, DEP, mrt_id, dim_eff])
            # процесс «Принят к учету» (часть залогов отклонена -> не попадут в основной залог)
            accepted = BOP_ACCEPTED if rng.random() < 0.9 else 2
            t_procmem.append([mrt_id, accepted, 1, 1, DEP, mrt_id])
            t_process.append([mrt_id, accepted, 1])
        if len(l_mortgage) >= 50000:
            cp.copy("ecl__stg.l_mortgage", ["dep_id", "id", "ens_id", "mortg_cost", "market_cost", "cli_dep_id", "cli_id", "secondaryfl", "pledgefl", "load_dttm"], l_mortgage)
            cp.copy("ecl__stg.l_mrtdea", ["dea_dep_id", "dea_id", "mrt_dep_id", "mrt_id", "cli_dep_id", "cli_id", "amount", "val_id", "dep_id", "id", "load_dttm"], l_mrtdea)
            cp.copy("ecl__stg.t_procmem", ["id", "bop_id", "nmem", "nord", "dep_id", "ord_id"], t_procmem)
            cp.copy("ecl__stg.t_process", ["id", "bop_id", "nstat"], t_process)
            l_mortgage, l_mrtdea, t_procmem, t_process = [], [], [], []
    cp.copy("ecl__stg.l_mortgage", ["dep_id", "id", "ens_id", "mortg_cost", "market_cost", "cli_dep_id", "cli_id", "secondaryfl", "pledgefl", "load_dttm"], l_mortgage)
    cp.copy("ecl__stg.l_mrtdea", ["dea_dep_id", "dea_id", "mrt_dep_id", "mrt_id", "cli_dep_id", "cli_id", "amount", "val_id", "dep_id", "id", "load_dttm"], l_mrtdea)
    cp.copy("ecl__stg.t_procmem", ["id", "bop_id", "nmem", "nord", "dep_id", "ord_id"], t_procmem)
    cp.copy("ecl__stg.t_process", ["id", "bop_id", "nstat"], t_process)

    # ---- события дефолта по триггерам (на уровне клиента/сделки) ----
    print("[*] события дефолта (банкротство/суд/мошенничество/RFM/реструктуризация)")
    bcy, ebcy, suits, deaprm = [], [], [], []
    rfm, mfo_restr, mfo_init_pd, fis_migr = [], [], [], []
    rfm_seen = set()
    # init_pd по всем refer (для SICR-by-PD условия f_stage)
    for (deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer) in deals:
        for rd in REPORT_DATES:
            mfo_init_pd.append([rd.isoformat(), rd.isoformat(), refer,
                                round(rng.uniform(0.01, 0.08), 6), round(rng.uniform(0.05, 0.2), 6)])
    cp.copy("ecl__stg.r_migr_mfo_init_pd", ["report_dt", "recognition_date", "refer_id", "fpd_lf", "fpd_12"], mfo_init_pd)

    suit_seq = 0
    for (deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer) in deals:
        if profile not in (3, 4):
            continue
        trig = rng.random()
        ddt = REPORT_DATES[0] - dt.timedelta(days=rng.randint(30, 200))
        if trig < 0.25:   # банкротство (судебное/внесудебное)
            if rng.random() < 0.5:
                ebcy.append([f"APP{deal_id}", biin(cli_id), ddt.isoformat(), rng.choice([1, 4, 5])])
            else:
                bcy.append([f"UUID-{deal_id}", ddt.isoformat(), biin(cli_id)])
        elif trig < 0.4:  # суд
            suit_seq += 1
            suits.append([suit_seq, ddt.isoformat(), ddt.isoformat(), biin(cli_id), ddt.isoformat(), f"D{deal_id}"])
        elif trig < 0.5:  # мошенничество (через t_deaprm)
            deaprm.append([DEP, deal_id, FRAUD_CAUSE_PRM, None, "Причина: мошенничество по договору"])
            deaprm.append([DEP, deal_id, FRAUD_DATE_PRM, ddt.isoformat(), None])
        elif trig < 0.6:  # RFM/МСБ
            # PK (biin, rfm_def_dt): у клиента несколько сделок -> дедуп по (biin, дате)
            rfm_key = (biin(cli_id), ddt.isoformat())
            if rfm_key not in rfm_seen:
                rfm_seen.add(rfm_key)
                rfm.append([rfm_key[0], rfm_key[1]])
        # реструктуризация: банковская (f_bank_restr_dt) генерится в срезах; МФО — здесь
        if rng.random() < 0.3:
            mfo_restr.append([refer, ddt.isoformat(), "МФО реструктуризация", 0])

    cp.copy("ecl__stg.bankruptcy", ["UUID", "LAST_UPDATE", "CLIENT_BIIN"], bcy)
    cp.copy("ecl__stg.extrajudicial_bankruptcy", ["INCOME_APP_NUMBER", "CLIENT_BIIN", "LAST_UPDATE", "STATEMENT_STATUS_ID"],
            [[r[0], r[1], r[2], r[3]] for r in ebcy])
    cp.copy("ecl__stg.d_law_suits", ["id", "jr_date", "filing_date", "biin", "filing_claim", "loan_id"], suits)
    cp.copy("ecl__stg.t_deaprm", ["dep_id", "id", "dea_id", "parvalue", "lparvalue"], deaprm)
    cp.copy("ecl__stg.r_migr_rfm_msb", ["biin", "rfm_def_dt"], rfm)
    cp.copy("ecl__stg.r_migr_mfo_restr", ["refer_id", "restr_dt", "reason_name", "arh"], mfo_restr)

    # лимит индивидуальной значимости (читается dbt-моделью f_indv_signfcnt) — масштаб ~ sdok
    cp.copy("ecl__stg.r_signfcnt_limit", ["limit_amount"], [[signfcnt_limit]])

    # индивидуальная существенность (мигрированная) — небольшой набор крупных клиентов
    seen_biin = set()
    for (deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer) in deals:
        if sdok >= large_exposure and biin(cli_id) not in seen_biin:
            seen_biin.add(biin(cli_id))
            fis_migr.append([biin(cli_id), REPORT_DATES[0].isoformat(),
                             '{"reason": "migr_cdw_large_exposure"}'])
    cp.copy("ecl__stg.f_indv_signfcnt_migr", ["biin", "metric_val", "calculated_from"], fis_migr)

    # ---- срезы по report_dt: f_init_ptf, f_eff_rate, dpd*, restr, indv_reserves ----
    print(f"[*] срезы report_dt: {[d.isoformat() for d in REPORT_DATES]}")
    indv_reserves = []
    for di, rd in enumerate(REPORT_DATES):
        fip, eff, ddd, ddrd, d30, brd = [], [], [], [], [], []
        for (deal_id, cli_id, product_id, branch_id, profile, base_dpd, sdok, sched_end, refer) in deals:
            if sched_end < rd:           # договор уже погашен по графику -> нет в срезе
                continue
            deal_no = f"D{deal_id}"
            # амортизация баланса по срезам
            amort = max(0.0, 1.0 - di * rng.uniform(0.03, 0.12))
            balance = round(max(0.0, sdok * amort * rng.uniform(0.7, 1.0)), 2)
            if balance <= 0:
                continue
            irr = round(balance * rng.uniform(0.0, 0.01), 2)
            # эволюция dpd по срезам
            if profile == 0:
                dpd = 0
            elif profile == 4:
                # оздоровление: dpd падает к 0 к поздним срезам
                dpd = max(0, base_dpd - di * rng.randint(40, 80))
            else:
                dpd = max(0, base_dpd + (di - 1) * rng.randint(-5, 25))
            status = 2 if dpd >= 91 else 1
            fip.append([rd.isoformat(), branch_id, f"Филиал {branch_id}", DEP, cli_id, DEP, deal_id, deal_no,
                        refer, product_id, PRODUCT_CODE[product_id],
                        round(balance * 0.7, 2), round(balance * 0.05, 2), round(balance * 0.75, 2),
                        round(balance * 0.1, 2), 0, round(balance * 0.1, 2), 0, 0,
                        balance, irr, status])
            eff.append([rd.isoformat(), DEP, deal_id, round(rng.uniform(18, 56), 4)])
            # DPD landed: текущий dpd для любого просроченного (см. ASSUMPTIONS §8 — для бакетов 2-6)
            if dpd >= 1:
                start = rd - dt.timedelta(days=dpd)
                ddrd.append([rd.isoformat(), deal_id, DEP, deal_no, cli_id, DEP, dpd, start.isoformat(), None, None])
            # NPL история + дата дефолта только при 91+ (когда-либо)
            if profile in (3, 4):
                # дата выхода в дефолт
                start = REPORT_DATES[0] - dt.timedelta(days=base_dpd)
                dflt_dt = start + dt.timedelta(days=91)
                cur_dpd_for_npl = dpd if dpd >= 91 else 91
                ddd.append([rd.isoformat(), deal_id, DEP, deal_no, cli_id, DEP, cur_dpd_for_npl,
                            start.isoformat(), dflt_dt.isoformat(), None, rd.isoformat(), None])
                # месяцы 30+ (для cure): месяц дефолта
                d30.append([rd.isoformat(), deal_id, DEP, deal_no, month_start(dflt_dt).isoformat(),
                            max(base_dpd, 91), max(base_dpd, 91)])
            # банковская реструктуризация (часть профилей 2/3)
            if profile in (2, 3) and rng.random() < 0.15:
                brd.append([rd.isoformat(), deal_id, DEP, deal_no, refer,
                            (rd - dt.timedelta(days=rng.randint(60, 300))).isoformat()])
            # индивидуальные коэффициенты резервов — на малую долю дефолтных сделок
            if profile == 3 and rng.random() < 0.05:
                indv_reserves.append([rd.isoformat(), deal_id, DEP, deal_no, refer,
                                      round(rng.uniform(0.2, 0.95), 4), HIST_FROM.isoformat(), HIST_TO.isoformat()])
        cp.copy("ecl__stg.f_init_ptf",
                ["report_dt", "bal_dep_id", "bal_dep_name", "cli_dep_id", "client_id", "dep_id", "dea_id", "doc_no",
                 "refer_id", "prod_id", "prod_code", "od", "od_pros", "od_sum", "percent", "percent_pros",
                 "percent_sum", "od_write_off", "percent_write_off", "balance", "irr", "status"], fip)
        cp.copy("ecl__stg.f_eff_rate", ["report_dt", "dep_id", "dea_id", "prc_rat_eff"], eff)
        cp.copy("ecl__stg.f_dpd_dflt_on_report_dt",
                ["report_dt", "deal_id", "deal_dep_id", "deal_no", "cli_id", "cli_dep_id", "days_past_due", "start_dt", "close_dt", "odw_update_dttm"], ddrd)
        cp.copy("ecl__stg.f_dpd_dflt_dt",
                ["report_dt", "deal_id", "deal_dep_id", "deal_no", "cli_id", "cli_dep_id", "days_past_due", "start_dt", "dflt_dt", "close_dt", "dpd_calc_dt", "odw_update_dttm"], ddd)
        cp.copy("ecl__stg.f_dpd30plus_month",
                ["report_dt", "deal_id", "deal_dep_id", "deal_no", "report_month", "max_dpd", "min_dpd"], d30)
        cp.copy("ecl__stg.f_bank_restr_dt",
                ["report_dt", "deal_id", "deal_dep_id", "deal_no", "refer_id", "metric_val"], brd)
        print(f"    {rd}: f_init_ptf={len(fip)}")
    cp.copy("ecl__stg.r_coef_indv_reserves",
            ["report_dt", "deal_id", "deal_dep_id", "deal_no", "refer_id", "metric_val", "valid_from", "valid_to"], indv_reserves)

    # ANALYZE для адекватных планов
    with conn.cursor() as cur:
        cur.execute("ANALYZE;")
    conn.commit()
    print("[OK] генерация завершена")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", default=os.environ.get("ECL_SCALE", "dev"), choices=["dev", "full"])
    ap.add_argument("--seed", type=int, default=int(os.environ.get("ECL_SEED", "42")))
    ap.add_argument("--host", default=os.environ.get("ECL_DB_HOST", "postgres"))
    ap.add_argument("--port", default=os.environ.get("ECL_DB_PORT", "5432"))
    ap.add_argument("--user", default=os.environ.get("ECL_DB_USER", "ecl"))
    ap.add_argument("--password", default=os.environ.get("ECL_DB_PASSWORD", "ecl"))
    ap.add_argument("--dbname", default=os.environ.get("ECL_DB_NAME", "ecl"))
    ap.add_argument("--seeds-only", action="store_true", help="только сгенерировать seeds r_coef_*")
    args = ap.parse_args()

    print(f"== Генерация r_coef_* seeds ==")
    write_coef_seeds()
    if args.seeds_only:
        return

    print(f"== Подключение к {args.host}:{args.port}/{args.dbname} (scale={args.scale}, seed={args.seed}) ==")
    conn = psycopg2.connect(host=args.host, port=args.port, user=args.user,
                            password=args.password, dbname=args.dbname)
    try:
        generate(conn, args.scale, args.seed)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
