"""Two small tables for the deck slide 'Suggestive evidence for mechanism 2: time value' (Anya 2026-12-02).

tabs/what_moves/time_by_income.tex
    Households in the bottom and in the top quarter of income, heads under 60: household income, hours worked
    per week by the heads, HEI in SD, minutes of cooking per 1,000 kcal of the groceries bought.
    One row is typed in from a published table of the American Time Use Survey: hours preparing food per week
    (7 x minutes per day / 60), persons 15 and older, 2014-16, household income at or below 130% of the
    poverty line (bottom column) and above 185% (top column). Source: Anekwe and Zeballos (2019),
    "Food-Related Time Use: Changes and Demographic Differences", USDA ERS EIB-213, Table 10, p. 28.
    Income is reported in brackets, so each quarter is made of whole brackets: the cut is the bracket whose
    cumulative share of households is nearest 25% (75%), within each year, projection-weighted.

tabs/what_moves/time_by_healthiness.tex
    Groceries by the healthiness score of the product module (0-2, 3, 4-5, 6-10): minutes of cooking per
    1,000 kcal (barcode minutes of build/prep_time, units bought x minutes per package over calories,
    all purchases 2004-2020) and real price per 1,000 kcal (module_time_price.parquet).

Reads final/final_reg_data.dta, interim/panel_dataset/panel_prep_time.parquet,
interim/health/upc_year_spending.parquet, interim/prep_time/upc_prep_package.parquet,
interim/what_moves/module_time_price.parquet.
"""
import sys
from pathlib import Path
_r = Path(__file__).resolve().parent
while not (_r / "paths.py").exists():
    _r = _r.parent
sys.path.insert(0, str(_r))
from paths import *

import numpy as np
import pandas as pd

OUT = tdir / 'what_moves'

# ---------------------------------------------------------------------------
# Table 1: households in the bottom and top quarter of income
# ---------------------------------------------------------------------------
hh = pd.read_stata(gdir / 'final_reg_data.dta', convert_categoricals=False,
                   columns=['hhid', 'year', 'projection_factor', 'real_income', 'hh_total_workhours',
                            'z_hei_usda', 'avg_age_hh_head'])
prep = pd.read_parquet(idir / 'panel_dataset' / 'panel_prep_time.parquet',
                       columns=['household_code', 'panel_year', 'prep_min_1000kcal'])
prep = prep.rename(columns={'household_code': 'hhid', 'panel_year': 'year'})
hh = hh.merge(prep, on=['hhid', 'year'], how='left')

# heads under 60, so that the bottom quarter is not mostly retirees
hh = hh[hh['avg_age_hh_head'] < 60].copy()

# bottom and top quarter of income within each year, whole brackets
hh['group'] = ''
for y in sorted(hh['year'].unique()):
    this_year = hh[hh['year'] == y]
    share = this_year.groupby('real_income')['projection_factor'].sum().sort_index().cumsum()
    share = share / this_year['projection_factor'].sum()
    low_cut = (share - 0.25).abs().idxmin()     # highest bracket of the bottom quarter
    high_cut = (share - 0.75).abs().idxmin()    # highest bracket below the top quarter
    hh.loc[(hh['year'] == y) & (hh['real_income'] <= low_cut), 'group'] = 'low'
    hh.loc[(hh['year'] == y) & (hh['real_income'] > high_cut), 'group'] = 'high'

# projection-weighted means of each column for the two groups
rows = {}
for group in ['low', 'high']:
    g = hh[hh['group'] == group]
    means = {}
    for v in ['real_income', 'hh_total_workhours', 'z_hei_usda', 'prep_min_1000kcal']:
        ok = g[v].notna()
        means[v] = np.average(g.loc[ok, v], weights=g.loc[ok, 'projection_factor'])
    means['n'] = len(g)
    rows[group] = means
    print(group, means)

lo, hi = rows['low'], rows['high']

# minutes per day preparing food, American Time Use Survey 2014-16 (EIB-213, Table 10), typed in
ATUS_MIN_DAY_LOW = 34.7     # household income at or below 130% of the poverty line
ATUS_MIN_DAY_HIGH = 24.3    # household income above 185% of the poverty line
atus_low = 7 * ATUS_MIN_DAY_LOW / 60
atus_high = 7 * ATUS_MIN_DAY_HIGH / 60

lines = [
    r'\begin{tabular}{lcc}',
    r'\toprule',
    r' & Bottom quarter & Top quarter \\',
    r' & of income & of income \\',
    r'\midrule',
    rf"Household income & \${1000 * round(10 * lo['real_income']):,.0f} & \${1000 * round(10 * hi['real_income']):,.0f} \\",
    rf"Hours worked per week, heads of household & {lo['hh_total_workhours']:.0f} & {hi['hh_total_workhours']:.0f} \\",
    rf"Hours preparing food per week, time-use survey$^\dagger$ & {atus_low:.1f} & {atus_high:.1f} \\",
    rf"HEI (SD) & {lo['z_hei_usda']:.2f} & {hi['z_hei_usda']:.2f} \\".replace('-', '$-$'),
    rf"Minutes of cooking per 1,000 kcal of groceries & {lo['prep_min_1000kcal']:.1f} & {hi['prep_min_1000kcal']:.1f} \\",
    r'\bottomrule',
    r'\end{tabular}',
]
(OUT / 'time_by_income.tex').write_text('\n'.join(lines) + '\n')
print('saved', OUT / 'time_by_income.tex')

# ---------------------------------------------------------------------------
# Table 2: groceries by healthiness of the product module
# ---------------------------------------------------------------------------
modules = pd.read_parquet(idir / 'what_moves' / 'module_time_price.parquet',
                          columns=['product_module_code', 'hi_bin', 'spend_g', 'cals'])

# real price per 1,000 kcal of each healthiness group
by_bin = modules.groupby('hi_bin')[['spend_g', 'cals']].sum()
price = 1000 * by_bin['spend_g'] / by_bin['cals']

# minutes of cooking per 1,000 kcal: units bought x minutes per package, over units bought x calories per package
bought = pd.read_parquet(idir / 'health' / 'upc_year_spending.parquet',
                         columns=['upc', 'product_module_code', 'quantity'])
package = pd.read_parquet(idir / 'prep_time' / 'upc_prep_package.parquet',
                          columns=['upc', 'product_module_code', 'min_pkg', 'kcal_pkg'])
package = package[package['kcal_pkg'] > 0]
bought = bought.merge(package, on=['upc', 'product_module_code'], how='inner')
bought = bought.merge(modules[['product_module_code', 'hi_bin']], on='product_module_code', how='inner')
bought['minutes'] = bought['quantity'] * bought['min_pkg']
bought['kcal'] = bought['quantity'] * bought['kcal_pkg']
by_bin_minutes = bought.groupby('hi_bin')[['minutes', 'kcal']].sum()
minutes = 1000 * by_bin_minutes['minutes'] / by_bin_minutes['kcal']
kcal_share = 100 * by_bin_minutes['kcal'] / by_bin_minutes['kcal'].sum()

bins = ['0-2', '3', '4-5', '6-10']
print(pd.DataFrame({'minutes': minutes, 'price': price, 'kcal_share': kcal_share}).reindex(bins))

lines = [
    r'\begin{tabular}{lcccc}',
    r'\toprule',
    r'Healthiness score of the product group & 0--2 & 3 & 4--5 & 6--10 \\',
    r' & (least healthy) & & & (most healthy) \\',
    r'\midrule',
    'Minutes of cooking per 1,000 kcal & ' + ' & '.join(f'{minutes[b]:.1f}' for b in bins) + r' \\',
    'Price per 1,000 kcal & ' + ' & '.join(rf'\${price[b]:.2f}' for b in bins) + r' \\',
    r'\bottomrule',
    r'\end{tabular}',
]
(OUT / 'time_by_healthiness.tex').write_text('\n'.join(lines) + '\n')
print('saved', OUT / 'time_by_healthiness.tex')
