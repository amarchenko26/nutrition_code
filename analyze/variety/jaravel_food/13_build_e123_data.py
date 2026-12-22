"""Data for E1-E3 (Anya, 2026-11-15): spending growth by price decile, barcode health by price decile, and spending growth
by healthiness tercile, by cooking time and by both (2026-12-22).

Reads  interim/variety/jaravel_food/hms_upc_year.parquet (11_), upc_health.parquet and upc_health_usda.parquet (12_),
       cells_2006_<END>/analysis_main.parquet (4_), rms_national/rms_upc_national_<y>.parquet; raw/products.tsv;
       interim/prep_time/upc_prep_minutes.parquet (minutes of cooking per session of each barcode).
Writes interim/variety/jaravel_food/e123/: e1_hms_cells.dta, e1_rms_cells.dta, e2_upc.dta, e3_groups.dta (read by 14_);
       e3_joint.parquet, e3_coverage.parquet (read by 15_); rms_upc_year_deciles.parquet (read by 18_).
E1  cell (module x decile) spending, deciles by Jaravel's rule in each year (current prices); annualized log growth x 100.
      Homescan: 2004-06 -> 2013-15 (/9, his HMS formula in 4a) and -> 2018-20 (/14); modules with all 10 deciles in every
                year from 2004 to the end year.
      RMS:      2006-07 -> 2014-15 (/8) and -> 2019-20 (/13); the Table 5 analysis cells (nominal and real growth).
E2  each barcode's Homescan price decile in the last year it is bought (2004-2020) and its own-label measures, the per-1,000
    kcal measures winsorized at the pooled p1/p99.
E3  spending growth of module x group cells, same windows, for three groupings of barcodes (Anya 2026-12-22):
      health  terciles of the Health Index per 1,000 kcal from the barcode's own USDA label, cut within module (modules with
              30+ such barcodes; cut points by value, each barcode once): 1 least healthy, 2 middle, 3 healthiest
      cook    minutes of cooking per session: 1 no cook (0 minutes), 2 little prep (under 15), 3 cook (15 or more)
      both    1 unhealthy no cook, 2 unhealthy cook, 3 healthy no cook, 4 healthy cook, where unhealthy / healthy are the
              least healthy / healthiest tercile and no cook / cook are groups 1 / 3 of cook
    A cell needs 10+ barcodes.  Also growth by price decile x health tercile and by group, spending pooled over modules.
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import *  # noqa: E402,F401,F403

OUT = DATA / 'e123'
OUT.mkdir(exist_ok=True)
hms = pd.read_parquet(DATA / 'hms_upc_year.parquet')
hms = hms[hms['quality_rank'].notna()].copy()           # his size trim
hms['quality_rank'] = hms['quality_rank'].astype(int)
health = pd.read_parquet(DATA / 'upc_health.parquet')

WIN = {'hms': {'base': [2004, 2005, 2006], 'his': ([2013, 2014, 2015], 9), 'ext': ([2018, 2019, 2020], 14)},
       'rms': {'base': [2006, 2007], 'his': ([2014, 2015], 8), 'ext': ([2019, 2020], 13)}}


def growth(S, src, keys):
    """S: frame with keys + year + spend. Returns keys + growth_his, growth_ext, w_his, w_ext (log mean spending)."""
    w = WIN[src]
    piv = S.pivot_table(index=keys, columns='year', values='spend', aggfunc='sum')
    base = piv.reindex(columns=w['base']).mean(axis=1, skipna=False)
    out = pd.DataFrame(index=piv.index)
    for k in ('his', 'ext'):
        yrs, n = w[k]
        end = piv.reindex(columns=yrs).mean(axis=1, skipna=False)
        out[f'growth_{k}'] = 100 * (np.log(end) - np.log(base)) / n
        allyrs = [y for y in range(w['base'][0], yrs[-1] + 1)]
        out[f'w_{k}'] = np.log(piv.reindex(columns=allyrs).mean(axis=1))
    return out.reset_index()


# ---------------- E1, Homescan ----------------
cells = hms.groupby(['product_module_code', 'quality_rank', 'year'], as_index=False)['spend'].sum()
e1 = growth(cells, 'hms', ['product_module_code', 'quality_rank'])
nd = cells.groupby(['product_module_code', 'year'])['quality_rank'].nunique().unstack('year')
for k in ('his', 'ext'):
    last = WIN['hms'][k][0][-1]
    ok = (nd.reindex(columns=range(2004, last + 1)) == 10).all(axis=1)
    e1[f'bal_{k}'] = e1['product_module_code'].map(ok).fillna(False).astype(int)
e1['src'] = 'hms'
print(f"E1 Homescan: modules balanced his {e1.loc[e1.bal_his == 1, 'product_module_code'].nunique()}, "
      f"ext {e1.loc[e1.bal_ext == 1, 'product_module_code'].nunique()} of {e1.product_module_code.nunique()}")
e1.to_stata(OUT / 'e1_hms_cells.dta', write_index=False, version=118)

# ---------------- E1, RMS (Table 5 cells) ----------------
rr = []
for E, k in ((2015, 'his'), (2020, 'ext')):
    a = pd.read_parquet(DATA / f'cells_2006_{E}' / 'analysis_main.parquet')
    t = a[['product_module_code', 'quality_rank']].copy()
    t['growth_nom'] = 100 * a['RMS_avg_Dlog_spending']
    t['growth_real'] = 100 * a['RMS_avg_Dlog_realspending_s57']
    t['w'] = np.log(a['RMS_avg_spending'])
    t['window'] = k
    rr.append(t)
pd.concat(rr).to_stata(OUT / 'e1_rms_cells.dta', write_index=False, version=118)

# ---------------- E2 ----------------
last = hms.sort_values('year').groupby('upc').tail(1)[['upc', 'product_module_code', 'year', 'quality_rank', 'spend']]
e2 = last.merge(health.drop(columns=['product_module_code', 'product_group_code']), on='upc', how='inner')
for c in ['addsugar_1000', 'sugar_1000', 'hi_1000']:
    lo, hi = e2[c].quantile([0.01, 0.99])
    e2[c + '_w'] = e2[c].clip(lo, hi)
e2['organic_pct'] = 100 * e2['organic']
print(f"E2 barcodes bought in Homescan: {len(last):,}; with added sugar {e2.addsugar_1000.notna().sum():,}, sugar "
      f"{e2.sugar_1000.notna().sum():,}, HI {e2.hi_1000.notna().sum():,}, organic coded {e2.organic.notna().sum():,}")
e2[['upc', 'product_module_code', 'year', 'quality_rank', 'spend', 'addsugar_1000_w', 'sugar_1000_w', 'hi_1000_w', 'organic_pct',
    'produce']].to_stata(OUT / 'e2_upc.dta', write_index=False, version=118)


# ---------------- E3: growth by healthiness, by cooking time, and by both ----------------
def terciles(df, col):
    """Tercile by value within module among barcodes with an own value; 1 = lowest values, 3 = highest."""
    x = df[['upc', 'product_module_code', col]].dropna()
    n = x.groupby('product_module_code')['upc'].transform('size')
    x = x[n >= 30].copy()
    q1 = x.groupby('product_module_code')[col].transform(lambda s: s.quantile(1 / 3))
    q2 = x.groupby('product_module_code')[col].transform(lambda s: s.quantile(2 / 3))
    x['health'] = np.where(x[col] <= q1, 1, np.where(x[col] <= q2, 2, 3))
    return x[['upc', 'health']]


def rms_upc_year():
    size = load_products()[['upc', 'size1_amount', 'multi']]
    out = []
    for y in range(2006, 2021):
        r = pd.read_parquet(RMS_NAT / f'rms_upc_national_{y}.parquet')
        r['upc'] = r['upc'].astype('int64')
        r = r[(r['total_units'] > 0) & (r['total_spending'] > 0)].merge(size, on='upc', how='inner')
        lo, hi = stata_pctile(r['size1_amount'], 1), stata_pctile(r['size1_amount'], 99)
        r = r[(r['size1_amount'] >= lo) & (r['size1_amount'] <= hi)].copy()
        r['price_adj'] = r['total_spending'] / r['total_units'] / (r['size1_amount'] * r['multi'])
        r = assign_deciles(r, 'price_adj')
        r['year'] = y
        out.append(r[['upc', 'product_module_code', 'year', 'quality_rank']].assign(spend=r['total_spending']))
    return pd.concat(out, ignore_index=True)


rms = rms_upc_year()
rms.to_parquet(OUT / 'rms_upc_year_deciles.parquet', index=False)

# Health Index from the barcode's own USDA label
health_usda = pd.read_parquet(DATA / 'upc_health_usda.parquet')[['upc', 'hi_1000']]

# cooking group of each barcode
prep = pd.read_parquet(idir / 'prep_time' / 'upc_prep_minutes.parquet', columns=['upc', 'min_session'])
prep['upc'] = prep['upc'].astype('int64')
prep['cook'] = np.where(prep['min_session'] == 0, 1, np.where(prep['min_session'] < 15, 2, 3))

grp_rows, joint_rows, cov_rows, pooled_rows = [], [], [], []
for src, panel in (('hms', hms), ('rms', rms)):
    sold = panel[['upc', 'product_module_code']].drop_duplicates('upc')
    t = terciles(sold.merge(health_usda, on='upc', how='left'), 'hi_1000')
    p = panel.merge(t, on='upc', how='left').merge(prep[['upc', 'cook']], on='upc', how='left')
    # both: the least healthy and healthiest terciles, no cook and cook
    p['both'] = np.nan
    p.loc[(p['health'] == 1) & (p['cook'] == 1), 'both'] = 1
    p.loc[(p['health'] == 1) & (p['cook'] == 3), 'both'] = 2
    p.loc[(p['health'] == 3) & (p['cook'] == 1), 'both'] = 3
    p.loc[(p['health'] == 3) & (p['cook'] == 3), 'both'] = 4

    for meas in ('health', 'cook', 'both'):
        q = p[p[meas].notna()]
        # share of spending on barcodes with a group, first and last year
        for yy in (WIN[src]['base'][0], WIN[src]['ext'][0][-1]):
            cov_rows.append(dict(src=src, measure=meas, year=yy,
                                 share=q.loc[q.year == yy, 'spend'].sum() / p.loc[p.year == yy, 'spend'].sum()))
        # cells with 10+ barcodes
        n_upc = q.groupby(['product_module_code', meas])['upc'].transform('nunique')
        q = q[n_upc >= 10]
        g = growth(q.groupby(['product_module_code', meas, 'year'], as_index=False)['spend'].sum(), src, ['product_module_code', meas])
        g = g.rename(columns={meas: 'grp'})
        g['src'], g['measure'] = src, meas
        grp_rows.append(g)
        # spending pooled over modules
        pg = growth(q.groupby([meas, 'year'], as_index=False)['spend'].sum(), src, [meas]).rename(columns={meas: 'grp'})
        pg['src'], pg['measure'] = src, meas
        pooled_rows.append(pg)
        print(f"E3 {src} {meas}: modules {g.product_module_code.nunique()}, cells {len(g):,}, barcodes {q.upc.nunique():,}", flush=True)

    # joint: price decile x health tercile, spending pooled over modules
    q = p[p['health'].notna()].rename(columns={'health': 'tercile'})
    j = growth(q.groupby(['quality_rank', 'tercile', 'year'], as_index=False)['spend'].sum(), src, ['quality_rank', 'tercile'])
    jt = growth(q.groupby(['tercile', 'year'], as_index=False)['spend'].sum(), src, ['tercile']).assign(quality_rank=0)
    jd = growth(q.groupby(['quality_rank', 'year'], as_index=False)['spend'].sum(), src, ['quality_rank']).assign(tercile=0)
    j = pd.concat([j, jt, jd], ignore_index=True)
    j['src'] = src
    joint_rows.append(j)
    # how the health terciles line up with the price deciles
    spend = q.groupby(['quality_rank', 'tercile'])['spend'].sum().unstack()
    one = q.drop_duplicates('upc')
    print(f"E3 {src}: healthiest tercile's share of spending by price decile "
          f"{(spend[3] / spend.sum(axis=1)).round(2).to_dict()}; rank correlation of tercile and decile, each barcode once, "
          f"{one[['tercile', 'quality_rank']].corr(method='spearman').iloc[0, 1]:.3f}")

g = pd.concat(grp_rows, ignore_index=True)
g['grp'] = g['grp'].astype(int)
g.to_stata(OUT / 'e3_groups.dta', write_index=False, version=118)
pd.concat(joint_rows, ignore_index=True).to_parquet(OUT / 'e3_joint.parquet', index=False)
cov = pd.DataFrame(cov_rows)
cov.to_parquet(OUT / 'e3_coverage.parquet', index=False)
print(cov.round(3).to_string(index=False))
print('growth of spending pooled over modules (% a year)')
print(pd.concat(pooled_rows)[['src', 'measure', 'grp', 'growth_his', 'growth_ext']].round(2).to_string(index=False))
