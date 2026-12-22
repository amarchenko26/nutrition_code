do "/Users/anyamarchenko/Documents/GitHub/nutrition_code/paths.do"
* E1-E3 regressions, module fixed effects, clustered by module.
* Reads  $idir/variety/jaravel_food/e123/e1_hms_cells.dta, e1_rms_cells.dta, e2_upc.dta, e3_groups.dta (13_build_e123_data.py).
* Writes $idir/variety/jaravel_food/e123/e123_results.dta (E1, E2: block, src, window, outcome, weight, term, b, se, p, N,
*        modules) and e3_results.csv (E3: one column of estimates and one of standard errors per regression);
*        both read by 15_make_e123_exhibits.py.
* E1: growth on price-decile dummies (and the decile number, with and without module fixed effects), weights log mean
*     cell spending.  E2: barcode measure on decile dummies, each barcode once or weighted by spending.  E3: growth of
*     module x group cells on group dummies, weights log mean spending (Anya 2026-12-22: health terciles from USDA labels,
*     cooking groups, and both).
version 18
set more off
local d "$idir/variety/jaravel_food/e123"
tempname P
postfile `P' str8 block str4 src str4 window str16 outcome str6 weight str10 term double(b se p N nmod) using "`d'/e123_results.dta", replace

* ---------------- E1 Homescan ----------------
use "`d'/e1_hms_cells.dta", clear
foreach k in his ext {
    preserve
    keep if bal_`k' == 1 & !missing(growth_`k')
    reghdfe growth_`k' ib1.quality_rank [aw=w_`k'], absorb(product_module_code) cluster(product_module_code)
    forvalues q = 2/10 {
        post `P' ("E1") ("hms") ("`k'") ("growth_nom") ("logsp") ("d`q'") (_b[`q'.quality_rank]) (_se[`q'.quality_rank]) ///
            (2*ttail(e(df_r), abs(_b[`q'.quality_rank]/_se[`q'.quality_rank]))) (e(N)) (e(N_clust))
    }
    reghdfe growth_`k' quality_rank [aw=w_`k'], absorb(product_module_code) cluster(product_module_code)
    post `P' ("E1") ("hms") ("`k'") ("growth_nom") ("logsp") ("slope_fe") (_b[quality_rank]) (_se[quality_rank]) ///
        (2*ttail(e(df_r), abs(_b[quality_rank]/_se[quality_rank]))) (e(N)) (e(N_clust))
    reg growth_`k' quality_rank [aw=w_`k'], cluster(product_module_code)
    post `P' ("E1") ("hms") ("`k'") ("growth_nom") ("logsp") ("slope_nofe") (_b[quality_rank]) (_se[quality_rank]) ///
        (2*ttail(e(df_r), abs(_b[quality_rank]/_se[quality_rank]))) (e(N)) (e(N_clust))
    restore
}
* ---------------- E1 RMS ----------------
use "`d'/e1_rms_cells.dta", clear
foreach k in his ext {
    foreach y in growth_nom growth_real {
        preserve
        keep if window == "`k'"
        reghdfe `y' ib1.quality_rank [aw=w], absorb(product_module_code) cluster(product_module_code)
        forvalues q = 2/10 {
            post `P' ("E1") ("rms") ("`k'") ("`y'") ("logsp") ("d`q'") (_b[`q'.quality_rank]) (_se[`q'.quality_rank]) ///
                (2*ttail(e(df_r), abs(_b[`q'.quality_rank]/_se[`q'.quality_rank]))) (e(N)) (e(N_clust))
        }
        reghdfe `y' quality_rank [aw=w], absorb(product_module_code) cluster(product_module_code)
        post `P' ("E1") ("rms") ("`k'") ("`y'") ("logsp") ("slope_fe") (_b[quality_rank]) (_se[quality_rank]) ///
            (2*ttail(e(df_r), abs(_b[quality_rank]/_se[quality_rank]))) (e(N)) (e(N_clust))
        reg `y' quality_rank [aw=w], cluster(product_module_code)
        post `P' ("E1") ("rms") ("`k'") ("`y'") ("logsp") ("slope_nofe") (_b[quality_rank]) (_se[quality_rank]) ///
            (2*ttail(e(df_r), abs(_b[quality_rank]/_se[quality_rank]))) (e(N)) (e(N_clust))
        restore
    }
}
* ---------------- E2 ----------------
use "`d'/e2_upc.dta", clear
foreach y in addsugar_1000_w sugar_1000_w hi_1000_w organic_pct {
    foreach wt in none spend {
        local W ""
        if "`wt'" == "spend" local W "[aw=spend]"
        reghdfe `y' ib1.quality_rank `W', absorb(product_module_code) cluster(product_module_code)
        forvalues q = 2/10 {
            post `P' ("E2") ("hms") ("") ("`y'") ("`wt'") ("d`q'") (_b[`q'.quality_rank]) (_se[`q'.quality_rank]) ///
                (2*ttail(e(df_r), abs(_b[`q'.quality_rank]/_se[`q'.quality_rank]))) (e(N)) (e(N_clust))
        }
        reghdfe `y' quality_rank `W', absorb(product_module_code) cluster(product_module_code)
        post `P' ("E2") ("hms") ("") ("`y'") ("`wt'") ("slope_fe") (_b[quality_rank]) (_se[quality_rank]) ///
            (2*ttail(e(df_r), abs(_b[quality_rank]/_se[quality_rank]))) (e(N)) (e(N_clust))
        summarize `y' `W' if e(sample)
        post `P' ("E2") ("hms") ("") ("`y'") ("`wt'") ("mean") (r(mean)) (r(sd)) (.) (r(N)) (.)
    }
}
postclose `P'

* ---------------- E3 ----------------
* One row per module x group.  grp is the group, growth_his and growth_ext the yearly growth of its spending to the
* first and to the second end window, w_his and w_ext the weights (log mean spending).  Clustered by module.
use "`d'/e3_groups.dta", clear
eststo clear

* Health: terciles of the Health Index (USDA labels) cut within module; 1 least healthy, 2 middle, 3 healthiest.
* Module fixed effects, so each tercile is compared with the least healthy tercile of its own module.
eststo health_hms_his: reghdfe growth_his ib1.grp [aw=w_his] if src == "hms" & measure == "health", absorb(product_module_code) cluster(product_module_code)
eststo health_hms_ext: reghdfe growth_ext ib1.grp [aw=w_ext] if src == "hms" & measure == "health", absorb(product_module_code) cluster(product_module_code)
eststo health_rms_his: reghdfe growth_his ib1.grp [aw=w_his] if src == "rms" & measure == "health", absorb(product_module_code) cluster(product_module_code)
eststo health_rms_ext: reghdfe growth_ext ib1.grp [aw=w_ext] if src == "rms" & measure == "health", absorb(product_module_code) cluster(product_module_code)

* Cooking: 1 no cook, 2 little prep, 3 cook.  No module fixed effects: four of five modules have barcodes of one
* cooking group only, so the comparison is across modules.
eststo cook_hms_his: regress growth_his ib1.grp [aw=w_his] if src == "hms" & measure == "cook", cluster(product_module_code)
eststo cook_hms_ext: regress growth_ext ib1.grp [aw=w_ext] if src == "hms" & measure == "cook", cluster(product_module_code)
eststo cook_rms_his: regress growth_his ib1.grp [aw=w_his] if src == "rms" & measure == "cook", cluster(product_module_code)
eststo cook_rms_ext: regress growth_ext ib1.grp [aw=w_ext] if src == "rms" & measure == "cook", cluster(product_module_code)

* Both: 1 unhealthy no cook, 2 unhealthy cook, 3 healthy no cook, 4 healthy cook.  No module fixed effects.
eststo both_hms_his: regress growth_his ib1.grp [aw=w_his] if src == "hms" & measure == "both", cluster(product_module_code)
eststo both_hms_ext: regress growth_ext ib1.grp [aw=w_ext] if src == "hms" & measure == "both", cluster(product_module_code)
eststo both_rms_his: regress growth_his ib1.grp [aw=w_his] if src == "rms" & measure == "both", cluster(product_module_code)
eststo both_rms_ext: regress growth_ext ib1.grp [aw=w_ext] if src == "rms" & measure == "both", cluster(product_module_code)

* Cooking and both with module fixed effects, printed only (not in the exhibits)
reghdfe growth_his ib1.grp [aw=w_his] if src == "hms" & measure == "cook", absorb(product_module_code) cluster(product_module_code)
reghdfe growth_ext ib1.grp [aw=w_ext] if src == "hms" & measure == "cook", absorb(product_module_code) cluster(product_module_code)
reghdfe growth_his ib1.grp [aw=w_his] if src == "rms" & measure == "cook", absorb(product_module_code) cluster(product_module_code)
reghdfe growth_ext ib1.grp [aw=w_ext] if src == "rms" & measure == "cook", absorb(product_module_code) cluster(product_module_code)

esttab health_* cook_* both_* using "`d'/e3_results.csv", replace plain wide nostar noobs nobaselevels ///
    b(%12.6f) se(%12.6f) stats(N N_clust, fmt(%12.0f %12.0f)) mtitles
