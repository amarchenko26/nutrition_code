"""Do richer households buy the healthy groceries that need no cooking? (Anya 2026-12-02, deck slide
'Time argument in prices'.)

Every barcode bought is put in one of four groups:
    healthy or unhealthy  = healthiness score of its product module 4-10 or 0-3
    no cooking or cooking = zero or positive minutes of cooking for the barcode (build/prep_time)
The table shows, for households in the bottom and in the top quarter of income (heads under 60, the income
groups of build_time_tradeoff_tables.py), the share of the calories they buy in each group, and for all
households with heads under 60 the real price paid per 1,000 kcal and the minutes of cooking per 1,000 kcal.

Reads final/final_reg_data.dta, interim/purchases_food, interim/prep_time/upc_prep_package.parquet,
interim/what_moves/module_time_price.parquet. Writes tabs/what_moves/healthy_quick_by_income.tex.
Takes about 5 minutes (17 years of purchases).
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

# households with heads under 60, and their income group within the year (whole income brackets)
hh = pd.read_stata(gdir / 'final_reg_data.dta', convert_categoricals=False,
                   columns=['hhid', 'year', 'projection_factor', 'real_income', 'avg_age_hh_head'])
hh = hh[hh['avg_age_hh_head'] < 60].copy()
hh['income_group'] = 'middle'
for y in sorted(hh['year'].unique()):
    this_year = hh[hh['year'] == y]
    share = this_year.groupby('real_income')['projection_factor'].sum().sort_index().cumsum()
    share = share / this_year['projection_factor'].sum()
    low_cut = (share - 0.25).abs().idxmin()     # highest bracket of the bottom quarter
    high_cut = (share - 0.75).abs().idxmin()    # highest bracket below the top quarter
    hh.loc[(hh['year'] == y) & (hh['real_income'] <= low_cut), 'income_group'] = 'low'
    hh.loc[(hh['year'] == y) & (hh['real_income'] > high_cut), 'income_group'] = 'high'
hh = hh.rename(columns={'hhid': 'household_code'})

# minutes of cooking and calories per package of each barcode
package = pd.read_parquet(idir / 'prep_time' / 'upc_prep_package.parquet', columns=['upc', 'min_pkg', 'kcal_pkg'])
package = package[package['kcal_pkg'] > 0].drop_duplicates('upc').set_index('upc')

# healthiness score of each product module
modules = pd.read_parquet(idir / 'what_moves' / 'module_time_price.parquet', columns=['product_module_code', 'claude_hi'])
score = modules.set_index('product_module_code')['claude_hi']

# sum calories, minutes and spending by income group and food group, one year of purchases at a time
yearly = []
for year in range(2004, 2021):
    p = pd.read_parquet(idir / 'purchases_food' / f'panel_year={year}',
                        columns=['household_code', 'product_module_code', 'total_price_paid_real_2013',
                                 'department_descr', 'upc', 'quantity'])
    p = p[p['department_descr'] != 'MAGNET DATA']
    p = p.merge(hh.loc[hh['year'] == year, ['household_code', 'income_group', 'projection_factor']], on='household_code')

    this_package = package.reindex(p['upc'].astype(str).str.zfill(12).values)
    units = p['quantity'].clip(lower=0).values
    weight = p['projection_factor'].values
    p['kcal'] = units * this_package['kcal_pkg'].values * weight
    p['minutes'] = units * this_package['min_pkg'].values * weight
    p['spend'] = p['total_price_paid_real_2013'].clip(lower=0).values * weight
    p['cooking'] = np.where(this_package['min_pkg'].values > 0, 'cooking', 'no cooking')
    p['hi'] = p['product_module_code'].astype(int).map(score)
    p = p[(p['kcal'] > 0) & p['hi'].notna()]
    p['healthy'] = np.where(p['hi'] >= 4, 'Healthy', 'Unhealthy')
    p['food_group'] = p['healthy'] + ', ' + p['cooking']

    yearly.append(p.groupby(['income_group', 'food_group'])[['kcal', 'minutes', 'spend']].sum())
    print(year, flush=True)

sums = pd.concat(yearly).groupby(['income_group', 'food_group']).sum()

# share of each income group's calories in each food group
kcal = sums['kcal'].unstack('income_group')
share_low = 100 * kcal['low'] / kcal['low'].sum()
share_high = 100 * kcal['high'] / kcal['high'].sum()

# price and minutes per 1,000 kcal of each food group, all households with heads under 60
all_hh = sums.groupby('food_group').sum()
price = 1000 * all_hh['spend'] / all_hh['kcal']
minutes = 1000 * all_hh['minutes'] / all_hh['kcal']

order = ['Healthy, no cooking', 'Healthy, cooking', 'Unhealthy, no cooking', 'Unhealthy, cooking']
print(pd.DataFrame({'share_low': share_low, 'share_high': share_high, 'price': price, 'minutes': minutes}).reindex(order).round(2))

lines = [
    r'\begin{tabular}{lcccc}',
    r'\toprule',
    r' & \multicolumn{2}{c}{\% of calories bought} & Price per & Minutes of cooking \\',
    r'\cmidrule(lr){2-3}',
    r'Groceries & Bottom quarter & Top quarter & 1,000 kcal & per 1,000 kcal \\',
    r' & of income & of income & & \\',
    r'\midrule',
]
for g in order:
    lines.append(rf'{g} & {share_low[g]:.1f} & {share_high[g]:.1f} & \${price[g]:.2f} & {minutes[g]:.0f} \\')
lines += [r'\bottomrule', r'\end{tabular}']
(tdir / 'what_moves' / 'healthy_quick_by_income.tex').write_text('\n'.join(lines) + '\n')
print('saved', tdir / 'what_moves' / 'healthy_quick_by_income.tex')
