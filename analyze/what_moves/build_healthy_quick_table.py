"""Do richer households buy the healthy groceries that need no cooking? (Anya 2026-12-02, deck slide
'Time argument in prices'.)

Every barcode bought is put in one of four groups:
    healthy or unhealthy  = healthiness score of its product module 4-10 or 0-3
    no cooking or cooking = zero or positive minutes of cooking for the barcode (build/prep_time)
The table shows, for households in the bottom and in the top quarter of income (heads under 60, the income
groups of build_time_tradeoff_tables.py), the share of the calories they buy in each group, and for all
households with heads under 60 the real price paid per 1,000 kcal and the minutes of cooking per 1,000 kcal.
Each row also names examples: three of the largest product modules of the group by calories.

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
modules = pd.read_parquet(idir / 'what_moves' / 'module_time_price.parquet', columns=['product_module_code', 'module', 'claude_hi'])

# sum calories, minutes and spending by income group, product module and cooking, one year of purchases at a time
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
    p['needs_cooking'] = this_package['min_pkg'].values > 0
    p = p[p['kcal'] > 0]

    yearly.append(p.groupby(['income_group', 'product_module_code', 'needs_cooking'], as_index=False)[['kcal', 'minutes', 'spend']].sum())
    print(year, flush=True)

sums = pd.concat(yearly)
sums = sums.merge(modules, on='product_module_code')      # modules without a healthiness score drop out here

# the four food groups
sums['food_group'] = 'Unhealthy, no cooking'
sums.loc[(sums['claude_hi'] < 4) & sums['needs_cooking'], 'food_group'] = 'Unhealthy, cooking'
sums.loc[(sums['claude_hi'] >= 4) & ~sums['needs_cooking'], 'food_group'] = 'Healthy, no cooking'
sums.loc[(sums['claude_hi'] >= 4) & sums['needs_cooking'], 'food_group'] = 'Healthy, cooking'

# share of each income group's calories in each food group, and top minus bottom
kcal = sums.groupby(['food_group', 'income_group'])['kcal'].sum().unstack('income_group')
share_low = 100 * kcal['low'] / kcal['low'].sum()
share_high = 100 * kcal['high'] / kcal['high'].sum()
difference = share_high - share_low

# price and minutes per 1,000 kcal of each food group, all households with heads under 60
all_hh = sums.groupby('food_group')[['kcal', 'minutes', 'spend']].sum()
price = 1000 * all_hh['spend'] / all_hh['kcal']
minutes = 1000 * all_hh['minutes'] / all_hh['kcal']

order = ['Healthy, no cooking', 'Healthy, cooking', 'Unhealthy, no cooking', 'Unhealthy, cooking']
print(pd.DataFrame({'share_low': share_low, 'share_high': share_high, 'difference': difference,
                    'price': price, 'minutes': minutes}).reindex(order).round(2))

# examples (Anya 2026-12-02): typed in from the largest modules of each food group by calories, printed here
by_module = sums.groupby(['food_group', 'module'])['kcal'].sum()
for g in order:
    print(g, (100 * by_module[g] / by_module[g].sum()).sort_values(ascending=False).head(6).round(1).to_dict())
examples = {'Healthy, no cooking': 'milk, cereal, bread',
            'Healthy, cooking': 'eggs, rice, fresh meat',
            'Unhealthy, no cooking': 'soda, cookies, chips',
            'Unhealthy, cooking': 'frozen pizza, boxed pasta dinners, hot dogs'}

lines = [
    r'\begin{tabular}{llccccc}',
    r'\toprule',
    r' & & \multicolumn{3}{c}{\% of calories bought} & Price per & Minutes of cooking \\',
    r'\cmidrule(lr){3-5}',
    r'Groceries & Examples & Bottom quarter & Top quarter & Top $-$ & 1,000 kcal & per 1,000 kcal \\',
    r' & & of income & of income & bottom & & \\',
    r'\midrule',
]
for g in order:
    sign = '+' if difference[g] >= 0 else '$-$'
    lines.append(rf'{g} & {examples[g]} & {share_low[g]:.1f} & {share_high[g]:.1f} & {sign}{abs(difference[g]):.1f} & \${price[g]:.2f} & {minutes[g]:.0f} \\')
lines += [r'\bottomrule', r'\end{tabular}']
(tdir / 'what_moves' / 'healthy_quick_by_income.tex').write_text('\n'.join(lines) + '\n')
print('saved', tdir / 'what_moves' / 'healthy_quick_by_income.tex')
