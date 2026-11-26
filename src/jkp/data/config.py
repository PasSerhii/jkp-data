from datetime import date, timedelta


def _previous_month_end(today: date | None = None) -> date:
    """Return the final calendar day of the month before ``today``."""
    current_date = date.today() if today is None else today
    return current_date.replace(day=1) - timedelta(days=1)


# Last completed calendar month kept in pipeline outputs. This is evaluated
# once when the process starts so every stage of a run uses the same cutoff.
END_DATE = _previous_month_end()

# Absolute floor for date-bearing source downloads and the standardized
# accounting panel, used when a run asks for complete history.
ACCOUNTING_START_DATE: date | None = date(1949, 12, 31)

# Longest lookback any characteristic needs, in monthly observations:
# ``seas_16_20`` requires 240. Everything else is 60 months (the ``ch5`` family,
# ``beta_60m``, ``ret_60_36``), 1260 trading days, or shorter.
MAX_LOOKBACK_MONTHS = 240

# Source history retained by a default run, counted back from END_DATE, so cost
# stays flat instead of growing a year every year.
#
# 23 rather than the bare 20 the 240-month lookback implies: that gate counts a
# security's own rows, not calendar months, and the shifts behind it are
# positional, so a security with missing months needs more than 20 calendar
# years to accumulate 240 observations. Measured on the USA monthly panel
# (1,849 securities mature enough to qualify), a 23-year window loses no
# security that a 26-year window keeps, while 22 loses one and 21 loses two.
# Shorten this only against a fresh measurement -- the emerging markets were
# not sampled, and their panels are gappier.
ROLLING_INPUT_YEARS = 23

# History kept in the per-country production CSVs, counted back from END_DATE.
# 0 emits everything, which a downstream re-seed needs.
#
# These CSVs feed an appending loader that only reads rows past the destination's
# high-water mark -- normally one month. 3 years rather than 2 months so that
# restatements keep propagating (the loader deletes and reinserts everything the
# file covers) and so a loader that has not run for a while still finds its
# overlap instead of leaving a permanent hole.
#
# Output only: every characteristic is still computed over the full input window,
# so trimming here changes no value in the rows that remain.
PRODUCTION_OUTPUT_YEARS = 3

# Bypass CRSP entirely and build the dataset from Compustat only. When True the
# pipeline skips all CRSP downloads/processing and mirrors the SAS `bypass_crsp=1`
# path: Compustat-only security files, FF risk-free rate (with last-month
# fallback) instead of the CRSP 30y T-bill, NYSE breakpoints from `comp_exchg=11`,
# and industry codes from Compustat only. The `jkp build --bypass-crsp/--no-bypass-crsp`
# flag overrides this default per run.
BYPASS_CRSP = True

# Also emit the alpha-beta production CSVs (per-country monthly characteristics
# and daily returns, with company name, sedol/cusip/isin, turnover, ILS values),
# mirroring the SAS `*_production_*` macros. Written under processed/production/.
PRODUCTION_OUTPUT = True

# Shared parallel workers for the indexed SECD/G_SECD batch downloads. The
# `jkp build --daily-download-workers` flag overrides this default per run.
# Measured on the 2026-07-26 full run: 2->4 workers scaled linearly (saturation
# 4.00x/4, zero retries) while the source RDS stayed at ~40% CPU and 13% of
# provisioned IOPS, so the client — not the database — was the limit.
# With workers > 1 the batch queue also overlaps the remaining sequential
# table downloads and the age anchor instead of running after them.
DAILY_DOWNLOAD_WORKERS = 8

# Hard ceiling on the above; also bounds the CLI flag. Raise only alongside
# evidence that the source database tolerates the extra concurrency.
MAX_DAILY_COMPUSTAT_DOWNLOAD_WORKERS = 8

# Independent rolling-window calculations executed concurrently by
# `roll_apply_daily`. The 19 (window, variable) combinations are independent and
# each writes its own parquet, but on the 2026-07-26 run they were issued
# serially at a mean of 22.7 of 128 cores. Keep this modest: each worker holds
# its own Polars collect buffers, and the peak depends on which jobs overlap.
# With 4, the same 23-year window peaked at 103 GiB on 2026-09-01 but at 440 GiB
# on 2026-09-24, when four 252-day jobs coincided -- 56 GiB short of the 496 GiB
# on r7i.16xlarge, and full history carries ~30% more daily rows. Set to 1 to
# restore fully sequential execution.
ROLLING_DAILY_WORKERS = 2

# Longest gap, in days, between two reports on one fiscal calendar before the
# calendar's run restarts, used by `one_row_per_date` to choose between two
# calendars on one date. Consecutive quarters are 89-92 days apart, semiannual
# reports or one missing quarter 181-184, and two missing quarters 273-276.
CALENDAR_RUN_MAX_GAP_DAYS = 200

# CRSP MSF / DSF row filters: 1 keeps the row, 0 drops it.
MAIN_FILTERS = {
    "primary_sec": 1,
    "common": 1,
    "obs_main": 1,
    "exch_main": 1,
}

# Number of portfolios characteristics are sorted into (e.g. 3 -> tertiles).
PORTFOLIO_PFS = 3

# Minimum number of stocks per (industry, month) group required for the
# group to contribute to characteristic breakpoints.
PORTFOLIO_BP_MIN_N = 10

# Minimum number of stocks a country-month needs to be eligible for the
# regional aggregation step.
REGIONAL_STOCKS_MIN = 5

# Minimum months of history (in months; multiplied by 21 trading days for
# daily aggregation) required for a characteristic to enter regional pfs.
REGIONAL_MONTHS_MIN = 5 * 12

# Minimum number of countries required for a regional portfolio to be
# reported.
REGIONAL_COUNTRIES_MIN = 3

# ISO-3 country codes excluded from regional aggregation (extreme
# inflation / hyperinflation regimes that distort returns).
REGIONAL_COUNTRY_EXCL = ("ZWE", "VEN")

# Themes version that keeps the old `cmp` file: the unsigned characteristics-managed
# portfolios (#297). Every other version writes `lms_cmp_{n}`, signed as `lms` signs `hml`.
UNSIGNED_CMP_VERSION = "v0"
# That version's file keeps its layout from before #323: US rows, five size groups.
UNSIGNED_CMP_SIZE_GROUPS = 5

# Size groupings of the characteristics-managed portfolios (#323), one file each:
# everything (`all`), `big` and `small`, or the five groups of `size_grp`.
CMP_SIZE_GROUPS = (1, 2, 5)

# A characteristics-managed group has a row only if the sample standard deviation of its
# characteristic is above this. Below it, the ranks would mostly order rounding noise. The value
# is our choice (#324), it is absolute, and it applies to every characteristic.
CMP_MIN_STD = 1e-10

# The 153 characteristics of JKP (2023) (themes v0), sorted first. `jkp portfolio`
# also sorts every other characteristic in a released themes version, and the
# themes files decide which factors are signed. Production default;
# tests override via `monkeypatch.setattr(..., PORTFOLIO_CHARS, ...)`.
PORTFOLIO_CHARS = [
    "age",
    "aliq_at",
    "aliq_mat",
    "ami_126d",
    "at_be",
    "at_gr1",
    "at_me",
    "at_turnover",
    "be_gr1a",
    "be_me",
    "beta_60m",
    "beta_dimson_21d",
    "betabab_1260d",
    "betadown_252d",
    "bev_mev",
    "bidaskhl_21d",
    "capex_abn",
    "capx_gr1",
    "capx_gr2",
    "capx_gr3",
    "cash_at",
    "chcsho_12m",
    "coa_gr1a",
    "col_gr1a",
    "cop_at",
    "cop_atl1",
    "corr_1260d",
    "coskew_21d",
    "cowc_gr1a",
    "dbnetis_at",
    "debt_gr3",
    "debt_me",
    "dgp_dsale",
    "div12m_me",
    "dolvol_126d",
    "dolvol_var_126d",
    "dsale_dinv",
    "dsale_drec",
    "dsale_dsga",
    "earnings_variability",
    "ebit_bev",
    "ebit_sale",
    "ebitda_mev",
    "emp_gr1",
    "eq_dur",
    "eqnetis_at",
    "eqnpo_12m",
    "eqnpo_me",
    "eqpo_me",
    "f_score",
    "fcf_me",
    "fnl_gr1a",
    "gp_at",
    "gp_atl1",
    "ival_me",
    "inv_gr1",
    "inv_gr1a",
    "iskew_capm_21d",
    "iskew_ff3_21d",
    "iskew_hxz4_21d",
    "ivol_capm_21d",
    "ivol_capm_252d",
    "ivol_ff3_21d",
    "ivol_hxz4_21d",
    "kz_index",
    "lnoa_gr1a",
    "lti_gr1a",
    "market_equity",
    "mispricing_mgmt",
    "mispricing_perf",
    "ncoa_gr1a",
    "ncol_gr1a",
    "netdebt_me",
    "netis_at",
    "nfna_gr1a",
    "ni_ar1",
    "ni_be",
    "ni_inc8q",
    "ni_ivol",
    "ni_me",
    "niq_at",
    "niq_at_chg1",
    "niq_be",
    "niq_be_chg1",
    "niq_su",
    "nncoa_gr1a",
    "noa_at",
    "noa_gr1a",
    "o_score",
    "oaccruals_at",
    "oaccruals_ni",
    "ocf_at",
    "ocf_at_chg1",
    "ocf_me",
    "ocfq_saleq_std",
    "op_at",
    "op_atl1",
    "ope_be",
    "ope_bel1",
    "opex_at",
    "pi_nix",
    "ppeinv_gr1a",
    "prc",
    "prc_highprc_252d",
    "qmj",
    "qmj_growth",
    "qmj_prof",
    "qmj_safety",
    "rd_me",
    "rd_sale",
    "rd5_at",
    "resff3_12_1",
    "resff3_6_1",
    "ret_1_0",
    "ret_12_1",
    "ret_12_7",
    "ret_3_1",
    "ret_6_1",
    "ret_60_12",
    "ret_9_1",
    "rmax1_21d",
    "rmax5_21d",
    "rmax5_rvol_21d",
    "rskew_21d",
    "rvol_21d",
    "sale_bev",
    "sale_emp_gr1",
    "sale_gr1",
    "sale_gr3",
    "sale_me",
    "saleq_gr1",
    "saleq_su",
    "seas_1_1an",
    "seas_1_1na",
    "seas_11_15an",
    "seas_11_15na",
    "seas_16_20an",
    "seas_16_20na",
    "seas_2_5an",
    "seas_2_5na",
    "seas_6_10an",
    "seas_6_10na",
    "sti_gr1a",
    "taccruals_at",
    "taccruals_ni",
    "tangibility",
    "tax_gr1a",
    "turnover_126d",
    "turnover_var_126d",
    "z_score",
    "zero_trades_126d",
    "zero_trades_21d",
    "zero_trades_252d",
]

# zero_trades truncates daily turnover to a multiple of 1/2**64 and sums it as Int128, so the
# sum is exact and the same in any row order, and stocks with the same daily turnovers tie on
# the turnover rank. A 252-day sum overflows only above 3.6e16 per day; the largest daily
# turnover on the 2026-11 data is 1e8.
DAILY_TURNOVER_FIXED_POINT_SCALE = 2.0**64

# (window_suffix, min_obs, variables) triples driving roll_apply_daily.
# min_obs is the per-group minimum observation count for each window.
# Variables can repeat across windows (e.g. zero_trades runs at 21d/126d/252d).
ROLLING_DAILY_SPECS: list[tuple[str, int, list[str]]] = [
    ("_21d", 15, ["rvol", "rmax", "skew", "capm_ext", "ff3", "hxz4", "dimsonbeta", "zero_trades"]),
    ("_126d", 60, ["zero_trades", "turnover", "dolvol", "ami"]),
    ("_252d", 120, ["rvol", "capm", "downbeta", "zero_trades", "prc_to_high", "mktvol"]),
    ("_1260d", 750, ["mktcorr"]),
]

# Floor on the standard deviation of raw USD `ret` over a rolling window. At or
# below it the window counts as constant and the return-based statistics
# (betas, residual vols and skews, correlations, residual momentum) are null.
# Our choice (#338): on the 2026-11 data, 1e-6 nulls no daily window beyond the
# exact-constant / 90%-zero rule and only the 11 residual-momentum windows per
# horizon whose returns vary by about 1e-9.
RET_MIN_STD = 1e-6

# Floor on the standard deviation of lagged NI/AT, the regressor of earnings
# persistence. At or below it `ni_ar1` and `ni_ivol` are null. Our choice (#338):
# on the 2026-11 data the windows below it vary by at most 3e-8 and give
# slopes near 4e5; the next windows vary by 3e-6 or more.
NI_AT_MIN_STD = 1e-6

# Floor on the standard deviation of the residuals that residual momentum scores.
# At or below it `resff3_12_1` and `resff3_6_1` are null: mean / std would divide
# by almost zero, so the score would be a wrong value set by how close the scored
# residuals happen to be (one stock with two residuals 1e-7 apart scored 585,175).
# Our choice (#347): on the 2026-11 data it nulls 2 `resff3_6_1` windows, neither
# in the published characteristics; 1e-5 would null 9 published stock-months.
RES_MOM_MIN_STD = 1e-6

PORTFOLIO_SETTINGS = {
    "end_date": END_DATE,
    "pfs": PORTFOLIO_PFS,
    "source": ["COMPUSTAT"],
    "wins_ret": True,
    "bps": "non_mc",
    "bp_min_n": PORTFOLIO_BP_MIN_N,
    "cmp": {"us": True, "int": True},
    "regional_pfs": {
        "country_excl": list(REGIONAL_COUNTRY_EXCL),
        "country_weights": "market_cap",
        "stocks_min": REGIONAL_STOCKS_MIN,
        "months_min": REGIONAL_MONTHS_MIN,
        "countries_min": REGIONAL_COUNTRIES_MIN,
    },
    "daily_pf": True,
    "ind_pf": True,
}
