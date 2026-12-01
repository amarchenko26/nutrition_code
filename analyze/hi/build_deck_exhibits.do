do "/Users/anyamarchenko/Documents/GitHub/nutrition_code/paths.do"
clear all
set graphics on 

use "$gdir/final_reg_data.dta", replace

// share of calories from ultra-processed foods (%), for the mechanisms table
// (the same variable as in the paper's table of the parts of the diet)
merge 1:1 hhid year using "$idir/movers/occupation_movers_panel.dta", keepusing(upf_share) keep(master match)
drop _merge

// shopping outcomes (build/expenditure/build_shopping_panel.py) and time-intensity outcomes
// (build/prep_time/build_prep_time_panel.py), for the shopping table and the time table
ren hhid household_code
ren year panel_year
merge 1:1 household_code panel_year using "$idir/panel_dataset/shopping_hh_year.dta", keep(master match)
drop _merge
merge 1:1 household_code panel_year using "$idir/panel_dataset/panel_prep_time.dta", ///
	keepusing(sh_open sh_little sh_cook sh_rte sh_open_rte sh_scratch ing_per_trip prep_min_1000kcal) keep(master match)
drop _merge
ren household_code hhid
ren panel_year year
xtset hhid year

// households of the same size at t-1, t and t+1
gen same_size = (hh_size == L.hh_size & hh_size == F.hh_size) if !missing(hh_size, L.hh_size, F.hh_size)

// ============================================================================

eststo clear

preserve 

// (1) OLS - no controls
// OLS beta, no HH fixed effects = .0028, t = 33
eststo m1: reghdfe z_hei_usda real_income [pw = projection_factor] if main_sample == 1, ///
	 cluster(fips)

// (2) OLS - with HH fixed effects
// OLS beta = .00015, t = 1.67
eststo m2: reghdfe z_hei_usda real_income [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

// (3) First stage
// first stage (beta = .327, t = 51)
eststo m3: reghdfejl real_income iv_income_fips [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) vce(cluster zip_code)

// (4) 2SLS FIPS
// 2SLS FIPS (beta = .0019***)
eststo m4: reghdfejl z_hei_usda (real_income=iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

// (5) Small-share HHs IV
// Small-share HHs: restrict to HHs whose cell is <25% of their zip's weight.
// These HHs' national wage shift can't mechanically drive their local area income.
// beta = .0024***
eststo m5: ivreghdfe z_hei_usda (real_income=iv_income_zip) [pw = projection_factor] ///
	if main_sample == 1 & cell_zip_share < 0.25, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

// (6) FD
// FD .001 t = 1.02
eststo m6: reghdfejl D.z_hei_usda (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

// (7) Forward diff
// Forward diff (t+1-t) on (t - t-1)
// beta = .0026, t = 1.88**
eststo m7: reghdfejl fz_hei_usda (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

// (8) Pre-trend
// placebo test -- regress future change in income on past change in nutrition
// -.00003, p = .848
eststo m8: ivreghdfe D.z_hei_usda (f_inc = f_iv) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

	
	
// ============================================================================
// The same forward-diff and pre-trend on the HEI from Syndigo labels
// (identical non-mover sample and spec; only the HI nutrition source differs)
// ============================================================================
eststo m7_syndigo: reghdfejl fz_hei_syndigo (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

eststo m8_syndigo: ivreghdfe D.z_hei_syndigo (f_inc = f_iv) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids hh_comp avg_age_hh_head) cluster(fips)

// Side-by-side: Syndigo vs USDA HI (forward diff = main IV result; pre-trend = placebo)
esttab m7 m7_syndigo m8 m8_syndigo, ///
	keep(D.real_income f_inc) b(4) se(4) ///
	star(* 0.10 ** 0.05 *** 0.01) ///
	mtitles("FwdDiff USDA" "FwdDiff Syndigo" "Pre-trend USDA" "Pre-trend Syndigo") ///
	stats(N, fmt(%9.0fc) labels("N"))

// Export to LaTeX
esttab m1 m2 m6 m7 m8 using "$tdir/results.tex", ///
	replace booktabs label ///
	b(3) se(3) ///
	star(* 0.10 ** 0.05 *** 0.01) ///
	mtitles("OLS" "OLS+HHFE" "First Diff" "Fwd Diff" "Pre-trends") ///
	keep(real_income D.real_income f_inc) ///
	varlabels(real_income "Income (t)" D.real_income "Income (t-1)" f_inc "Income (t+1)") ///
	stats(N r2, fmt(%9.0fc %9.4f) labels("N" "R-squared")) ///
	nonotes
	
	
esttab m4 m5 using "$tdir/results_robust.tex", ///
	replace booktabs label ///
	b(3) se(3) ///
	star(* 0.10 ** 0.05 *** 0.01) ///
	mtitles("2SLS" "2SLS Small Share") ///
	keep(real_income) ///
	varlabels(real_income "Income (t)" D.real_income "Income (t-1)" f_inc "Income (t+1)") ///
	stats(N r2, fmt(%9.0fc %9.4f) labels("N" "R-squared")) ///
	nonotes
	
restore 



*------------------------------------------------------------
* Forward difference regression by quartile
*------------------------------------------------------------
cap drop inc_q
estimates clear 

// Sort HHs by baseline income
bysort hhid (year): gen baseline_income = real_income[1]
xtile inc_q = baseline_income [aw=projection_factor], nquantiles(4)

// the main regression (7) within each quartile: HEI from USDA labels, change t to t+1
forvalues q = 1/4 {
	reghdfejl fz_hei_usda (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1 & inc_q == `q', ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
    
	estimates store iv_q`q'
}

// the main regression (7) on all four quartiles together, for the dashed "Overall" line
reghdfejl fz_hei_usda (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
local overall = _b[D.real_income]

set graphics on
coefplot iv_q*, keep(D.real_income) ///
    rename(D.real_income = " ") ///
    xtitle("Income quartile", size(medlarge)) ytitle("IV effect on Nutrition (std. dev. per $10k)", size(medlarge)) ///
    title("Effect of Income on Nutrition by Baseline Income") ///
    vertical yline(0, lcolor(gray) lpattern(solid)) ciopts(recast(rcap) lwidth(medthick)) ///
    p1(mcolor(navy) ciopts(recast(rcap) lwidth(medthick) lcolor(navy))) ///   // project palette, no yellow (2026-11-05)
    p2(mcolor(maroon) ciopts(recast(rcap) lwidth(medthick) lcolor(maroon))) ///
    p3(mcolor("252 141 89") ciopts(recast(rcap) lwidth(medthick) lcolor("252 141 89"))) ///
    p4(mcolor(gs8) ciopts(recast(rcap) lwidth(medthick) lcolor(gs8))) ///
    yline(`overall', lcolor(black) lpattern(shortdash) lwidth(medthick)) legend(off) ///
    text(`=`overall' + .015' .57 "Overall", color(black) size(medlarge)) ///
    xlabel(.7 "Q1 (Lowest)" .9 "Q2" 1.1 "Q3" 1.3 "Q4 (Highest)", labsize(medlarge)) ///
    ylabel(, labsize(medlarge))

graph export "$fdir/baseline_inc.png", replace width(2400)

// Export one blank one 
coefplot iv_q*, keep(D.real_income) ///
    rename(D.real_income = " ") ///
    xtitle("Income quartile", size(medlarge)) ytitle("IV effect on Nutrition (std. dev. per $10k)", size(medlarge)) ///
    title("Effect of Income on Nutrition by Baseline Income") ///
    vertical yline(0, lcolor(gray) lpattern(solid)) ///
    yline(`overall', lcolor(black) lpattern(shortdash) lwidth(medthick)) legend(off) ///
    text(`=`overall' + .015' .57 "Overall", color(black) size(medlarge)) ///
    xlabel(.7 "Q1 (Lowest)" .9 "Q2" 1.1 "Q3" 1.3 "Q4 (Highest)", labsize(medlarge)) ///
    ylabel(, labsize(medlarge)) ///
    mcolor(white) mlcolor(white) ciopts(recast(rcap) lwidth(medthick) lcolor(white))
	
graph export "$fdir/baseline_inc_blank.png", replace width(2400)

	
// 2SLS by quintile
forvalues q = 1/4 {
	reghdfejl real_income iv_income_fips [pw = projection_factor] if main_sample == 1 & inc_q == `q', ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
    
	estimates store iv_q`q'
}


*------------------------------------------------------------
* Binned scatter plots using fitted (instrumented) income
*------------------------------------------------------------

* Flag households where occupation never changes from baseline
bysort hhid (year): gen baseline_occ = male_head_occupation[1]
gen occ_match = (male_head_occupation == baseline_occ)
bysort hhid: egen occupation_stable = min(occ_match)

reghdfejl z_hei_usda (real_income = iv_income_fips) ///
    [pw = projection_factor] if main_sample == 1 & occupation_stable==1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)


*------------------------------------------------------------
* Binned scatter plots using fitted (instrumented) income
*------------------------------------------------------------

* --- 1. First stage: get fitted values of income -----------

cap drop Dhat_income fhat_income r_fhi r_Dhat r_dhi r_fhat

* Forward diff first stage
reghdfe D.real_income D.iv_income_fips [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
predict Dhat_income, xb        // fitted instrumented income

* Pre-trend first stage  
reghdfe f_inc f_iv [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
predict fhat_income, xb        // fitted instrumented income


* --- 2. Residualize Y and fitted X on FEs ------------------
* binscatter can't absorb HDFEs, so partial them out manually

* -- Forward diff --
reghdfe fz_hei_usda [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips) resid
predict r_fhi, resid

reghdfe Dhat_income [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips) resid
predict r_Dhat, resid

* -- Pre-trend --
reghdfe D.z_hei_usda [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips) resid
predict r_dhi, resid

reghdfe fhat_income [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips) resid
predict r_fhat, resid


* --- 3. Binned scatter plots --------------------------------

binscatter r_fhi r_Dhat [aw = projection_factor], ///
    nquantiles(15) ///
    xtitle("{&Delta} Instrumented Income Year Prior", size(medlarge)) ///
    ytitle("{&Delta} Nutrition Year After", size(medlarge)) ///
    title("Forward Difference", size(large)) ///
    xlabel(, labsize(medlarge)) ///
    ylabel(, labsize(medlarge)) ///
    lcolor(navy) mcolor(navy) ///
    name(g1, replace)

* Pre-trend placebo (expect flat/zero)
binscatter r_dhi r_fhat [aw = projection_factor], ///
    nquantiles(15) ///
    xtitle("{&Delta} Instrumented Income Year After", size(medlarge)) ///
    ytitle("{&Delta} Nutrition Year Prior", size(medlarge)) ///
    title("Pre-trend", size(large)) ///
    xlabel(, labsize(medlarge)) ///
    ylabel(, labsize(medlarge)) ///
    lcolor(maroon) mcolor(maroon) ///
    name(g2, replace)

* --- 4. Combine ---------------------------------------------
graph combine g1 g2, ///
    cols(2) ///
    ycommon xsize(7) ysize(3.5)

graph export "$fdir/iv_binscatter.png", replace width(2400)



*------------------------------------------------------------
* Other outcomes
*------------------------------------------------------------

local diet_vars  total_cals whole produce sugar_per_1000cal
local spend_vars spend_total spend_produce spend_share_produce spend_high_sugar spend_soda 

foreach var in `diet_vars' `spend_vars' {
    cap gen f_`var' = F.`var' - `var'
}

************* Diet vars
foreach var in `diet_vars' {
	quietly eststo f_`var': ivreghdfe f_`var' (D.real_income=D.iv_income_fips) ///
        [pw = projection_factor] if main_sample == 1, ///
		absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
    quietly summarize `var' [aw = projection_factor] if e(sample)     // mean of the outcome itself, not of its change
    local mean_`var' = r(mean)
    estadd scalar mean_y = `mean_`var'': f_`var'
}

************* Spend vars
foreach var in `spend_vars' {
	
	quietly eststo f_`var': ivreghdfe f_`var' (D.real_income=D.iv_income_fips) ///
        [pw = projection_factor] if main_sample == 1, ///
		absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
    quietly summarize `var' [aw = projection_factor] if e(sample)     // mean of the outcome itself, not of its change
    local mean_`var' = r(mean)
    estadd scalar mean_y = `mean_`var'': f_`var'
}

// ---- the mechanisms table of the deck (Anya 2026-12-01)
// Total food spending in dollars per month and calories per month: households of
// the same size at t-1, t and t+1. High sugar and sugar density as before. Then
// the share of calories from ultra-processed foods. Produce share of spending removed.
// "Mean outcome" is the mean of the outcome itself in the regression sample
// (until 2026-12-01 it was the mean of the change from t to t+1, which is negative).

// change from t to t+1 in food spending per month (spend_month, dollars, from the shopping panel)
gen f_spend_month = F.spend_month - spend_month

// calories per month, and their change from t to t+1
gen cals_month = total_cals / 12
gen f_cals_month = F.cals_month - cals_month

// change from t to t+1 in the ultra-processed share of calories
gen f_upf_share = F.upf_share - upf_share

// food spending per month, households of the same size
eststo t_spend_month: ivreghdfe f_spend_month (D.real_income=D.iv_income_fips) ///
	[pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
quietly summarize spend_month [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean): t_spend_month

// calories per month, households of the same size
eststo t_cals_month: ivreghdfe f_cals_month (D.real_income=D.iv_income_fips) ///
	[pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
quietly summarize cals_month [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean): t_cals_month

// ultra-processed share of calories
eststo t_upf_share: ivreghdfe f_upf_share (D.real_income=D.iv_income_fips) ///
	[pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
quietly summarize upf_share [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean): t_upf_share

esttab t_spend_month f_spend_high_sugar t_cals_month f_sugar_per_1000cal t_upf_share ///
    using "$tdir/expenditure.tex", replace ///
    keep(D.real_income) varlabels(D.real_income " ") ///
    b(3) se(3) ///
    star(* 0.10 ** 0.05 *** 0.01) ///
	mlabels("Total (per month)" "High sugar (per year)" "Calories (per month)" "Sugar density" "Ultra-processed share") ///
    mgroups("Expenditure (dollars)" "Nutrition Components", pattern(1 0 1 0 0) ///
        prefix(\multicolumn{@span}{c}{) suffix(}) ///
        span erepeat(\cmidrule(lr){@span})) ///
    collabels(none) ///
    booktabs ///
    stats(mean_y N, fmt(%9.2fc %9.0fc) labels("Mean outcome" "N")) ///
    nonotes

	
************* Health vars
local health_vars any_diabetes obesity any_metabolic_disease cholesterol diabetes_type2 heart_disease hypertension

// change from t to t+1 in each health variable
foreach var in `health_vars' {
    gen f_`var' = F.`var' - `var'
}

foreach var in `health_vars' {
    eststo `var': ivreghdfe f_`var' (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

    quietly summarize `var' if e(sample)
    local mean_`var' = r(mean)
    estadd scalar mean_y = `mean_`var'': `var'
}

esttab any_metabolic_disease any_diabetes obesity cholesterol  ///
    using "$tdir/health.tex", replace ///
    keep(D.real_income) varlabels(D.real_income " ") ///
    b(3) se(3) ///
    star(* 0.10 ** 0.05 *** 0.01) ///
	mlabels("Any Metabolic Disease" "Any Diabetes" "Obesity" "High Cholesterol") ///
    collabels(none) ///
    booktabs ///
    stats(mean_y N, fmt(%9.3fc %9.0fc) labels("Mean outcome" "N")) ///
    nonotes
	
	
// ============================================================================
// WHO DO THE SHOCKS HIT: tabs/labor_supply/shock_by_occupation.tex (a slide of the deck)
// The shock by occupation type, on the main sample (Anya 2026-12-01; the table
// was on all households, retirees included).
// Rows: the household's occupation type in year t. Everyone in the main sample
// was employed at t-1, so "Not employed" is households that stopped working at t.
// ============================================================================

// the shock: change from t-1 to t in the income of the household's group in other counties ($10,000)
gen d_iv = D.iv_income_fips / 10

// 100 if the shock is negative
gen neg_shock = 100 * (d_iv < 0) if !missing(d_iv)

// occupation type at t (occ_src: the male head's occupation, else the female head's)
gen occ_bin = .
replace occ_bin = 1 if inrange(occ_src, 1, 4)
replace occ_bin = 2 if inlist(occ_src, 5, 6, 11)
replace occ_bin = 3 if inlist(occ_src, 8, 9)
replace occ_bin = 4 if inlist(occ_src, 10, 12)

// columns: N, share of household-years (%), mean, SD, share with a negative shock (%)
quietly count if main_sample == 1 & !missing(d_iv)
local N_all = r(N)
matrix S = J(5, 5, .)

// white collar
quietly summarize d_iv if main_sample == 1 & occ_bin == 1
matrix S[1,1] = r(N)
matrix S[1,2] = 100 * r(N) / `N_all'
matrix S[1,3] = r(mean)
matrix S[1,4] = r(sd)
quietly summarize neg_shock if main_sample == 1 & occ_bin == 1
matrix S[1,5] = r(mean)

// blue collar
quietly summarize d_iv if main_sample == 1 & occ_bin == 2
matrix S[2,1] = r(N)
matrix S[2,2] = 100 * r(N) / `N_all'
matrix S[2,3] = r(mean)
matrix S[2,4] = r(sd)
quietly summarize neg_shock if main_sample == 1 & occ_bin == 2
matrix S[2,5] = r(mean)

// service and other
quietly summarize d_iv if main_sample == 1 & occ_bin == 3
matrix S[3,1] = r(N)
matrix S[3,2] = 100 * r(N) / `N_all'
matrix S[3,3] = r(mean)
matrix S[3,4] = r(sd)
quietly summarize neg_shock if main_sample == 1 & occ_bin == 3
matrix S[3,5] = r(mean)

// not employed at t
quietly summarize d_iv if main_sample == 1 & occ_bin == 4
matrix S[4,1] = r(N)
matrix S[4,2] = 100 * r(N) / `N_all'
matrix S[4,3] = r(mean)
matrix S[4,4] = r(sd)
quietly summarize neg_shock if main_sample == 1 & occ_bin == 4
matrix S[4,5] = r(mean)

// total
quietly summarize d_iv if main_sample == 1 & !missing(d_iv)
matrix S[5,1] = r(N)
matrix S[5,2] = 100 * r(N) / `N_all'
matrix S[5,3] = r(mean)
matrix S[5,4] = r(sd)
quietly summarize neg_shock if main_sample == 1 & !missing(d_iv)
matrix S[5,5] = r(mean)

matrix rownames S = "White collar" "Blue collar" "Service/other" "Not employed" "Total"
matrix colnames S = "N" "Share" "Mean" "SD" "Share neg."

esttab matrix(S, fmt(%12.0fc 1 3 3 1)) using "$tdir/labor_supply/shock_by_occupation.tex", ///
	replace booktabs nomtitles nonotes


// ============================================================================
// THE INCOME IV ON SHOPPING
// tabs/what_moves/iv_shopping.tex        spending, trips and store types
// tabs/what_moves/iv_shopping_store.tex  the main store
// (tables of the paper and slides of the deck; moved here on 2026-12-01 from
// analyze/what_moves/build_iv_shopping.do)
//
// Every regression is the main regression (7) with another outcome: the change
// in the outcome from t to t+1 on the income change. Spending and trips are
// household totals, so they are on households of the same size at t-1, t and t+1.
// No placebo regressions (Anya 2026-12-01).
// ============================================================================

// distance capped at 100 km; main store in the home ZIP as a percent
replace dist_km = min(dist_km, 100) if !missing(dist_km)
gen samezip = 100 * same_zip

// switched main store between t and t+1 (percent)
gen sw_main = 100 * (F.main_store != main_store) if !missing(F.main_store, main_store)

// switched to a main store farther from home (percent)
gen far_main = 100 * (F.dist_km > dist_km & F.main_store != main_store) if !missing(F.dist_km, dist_km, F.main_store, main_store)

eststo clear

// ---------------------------------------------------- A. Spending and trips, households of the same size

// food spending per month
eststo a1: ivreghdfe FD.spend_month (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize spend_month [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// shopping trips per week
eststo a2: ivreghdfe FD.trips_week (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize trips_week [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

esttab a1 a2 using "$tdir/what_moves/iv_shopping.tex", replace fragment booktabs ///
	keep(D.real_income) varlabels(D.real_income "Estimate") ///
	b(a2) se(a2) star(* 0.10 ** 0.05 *** 0.01) ///
	mgroups("Food spending" "Shopping trips", pattern(1 1)) ///
	mlabels("per month (dollars)" "per week") ///
	collabels(none) nonumbers ///
	stats(mean_y fs_F N, fmt(a3 %9.0fc %9.0fc) labels("Mean of the outcome" "First-stage F" "Household-years")) ///
	prehead("{" "\def\sym#1{\ifmmode^{#1}\else\(^{#1}\)\fi}" "\begin{tabular}{@{}l@{}}" "\textit{A. Spending and trips, households of the same size} \tabularnewline" "\begin{tabular}{l*{2}{c}}" "\toprule") ///
	posthead("\midrule") prefoot("\midrule") postfoot("\bottomrule" "\end{tabular} \tabularnewline[8pt]")

// ---------------------------------------------------- B. Share of food spending by store type (%)

// grocery stores
eststo b1: ivreghdfe FD.sh_grocery (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_grocery [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// discount and dollar stores
eststo b2: ivreghdfe FD.sh_discount (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_discount [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// warehouse clubs
eststo b3: ivreghdfe FD.sh_club (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_club [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// drug stores
eststo b4: ivreghdfe FD.sh_drug (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_drug [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// convenience stores
eststo b5: ivreghdfe FD.sh_conv (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_conv [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

esttab b1 b2 b3 b4 b5 using "$tdir/what_moves/iv_shopping.tex", append fragment booktabs ///
	keep(D.real_income) varlabels(D.real_income "Estimate") ///
	b(a2) se(a2) star(* 0.10 ** 0.05 *** 0.01) ///
	mgroups("Grocery" "Discount and" "Warehouse" "Drug" "Convenience", pattern(1 1 1 1 1)) ///
	mlabels("stores" "dollar stores" "clubs" "stores" "stores") ///
	collabels(none) nonumbers ///
	stats(mean_y fs_F N, fmt(a3 %9.0fc %9.0fc) labels("Mean of the outcome" "First-stage F" "Household-years")) ///
	prehead("\textit{B. Share of food spending (\%)} \tabularnewline" "\begin{tabular}{l*{5}{c}}" "\toprule") ///
	posthead("\midrule") prefoot("\midrule") postfoot("\bottomrule" "\end{tabular}" "\end{tabular}" "}")

// ---------------------------------------------------- The main store (the store with the most food spending): a table of its own

// switched main store
eststo c1: ivreghdfe sw_main (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sw_main [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// switched to a store farther from home
eststo c2: ivreghdfe far_main (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize far_main [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// main store in the home ZIP
eststo c3: ivreghdfe FD.samezip (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize samezip [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// distance to the main store
eststo c4: ivreghdfe FD.dist_km (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize dist_km [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// Health Index of the food the main store sells
eststo c5: ivreghdfe FD.store_hi (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize store_hi [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

// median income of the ZIPs of the main store's shoppers
eststo c6: ivreghdfe FD.store_zipinc (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize store_zipinc [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)

esttab c1 c2 c3 c4 c5 c6 using "$tdir/what_moves/iv_shopping_store.tex", replace fragment booktabs ///
	keep(D.real_income) varlabels(D.real_income "Estimate") ///
	b(a2) se(a2) star(* 0.10 ** 0.05 *** 0.01) ///
	mgroups("Switched" "Switched to a" "Main store in" "Distance to" "Health Index of" "Income of its", pattern(1 1 1 1 1 1)) ///
	mlabels("main store (\%)" "farther store (\%)" "home ZIP (\%)" "main store (km)" "the food it sells" "shoppers (1,000 dollars)") ///
	collabels(none) nonumbers ///
	stats(mean_y fs_F N, fmt(a3 %9.0fc %9.0fc) labels("Mean of the outcome" "First-stage F" "Household-years")) ///
	prehead("{" "\def\sym#1{\ifmmode^{#1}\else\(^{#1}\)\fi}" "\begin{tabular}{l*{6}{c}}" "\toprule") ///
	posthead("\midrule") prefoot("\midrule") postfoot("\bottomrule" "\end{tabular}" "}")


// ============================================================================
// THE INCOME IV ON THE TIME INTENSITY OF GROCERIES: tabs/what_moves/iv_time.tex
// (a table of the paper; moved here on 2026-12-01 from analyze/what_moves/build_iv_time.do)
// Estimate and placebo as in the shopping table.
// ============================================================================

eststo clear

// ---------------------------------------------------- A. Preparation score, and shares of food spending (%)

// preparation score of the groceries (1-9)
eststo t1: ivreghdfe FD.prep_time_raw (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize prep_time_raw [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t1p: ivreghdfe L2D.prep_time_raw (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// open and eat
eststo t2: ivreghdfe FD.sh_open (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_open [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t2p: ivreghdfe L2D.sh_open (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// ready-to-eat meals
eststo t3: ivreghdfe FD.sh_rte (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_rte [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t3p: ivreghdfe L2D.sh_rte (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// open and eat or ready-to-eat
eststo t4: ivreghdfe FD.sh_open_rte (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_open_rte [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t4p: ivreghdfe L2D.sh_open_rte (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// little preparation
eststo t5: ivreghdfe FD.sh_little (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_little [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t5p: ivreghdfe L2D.sh_little (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// cooking
eststo t6: ivreghdfe FD.sh_cook (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_cook [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t6p: ivreghdfe L2D.sh_cook (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// scratch ingredients
eststo t7: ivreghdfe FD.sh_scratch (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize sh_scratch [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t7p: ivreghdfe L2D.sh_scratch (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

esttab t1 t2 t3 t4 t5 t6 t7 using "$tdir/what_moves/iv_time.tex", replace fragment booktabs ///
	keep(D.real_income) varlabels(D.real_income "Estimate") ///
	b(a2) se(a2) star(* 0.10 ** 0.05 *** 0.01) ///
	mgroups("Preparation" "Open and" "Ready-to-eat" "Open and eat or" "Little" "Cooking" "Scratch", pattern(1 1 1 1 1 1 1)) ///
	mlabels("score (1-9)" "eat" "meals" "ready-to-eat" "preparation" " " "ingredients") ///
	collabels(none) nonumbers ///
	stats(mean_y fs_F N, fmt(a3 %9.0fc %9.0fc) labels("Mean of the outcome" "First-stage F" "Household-years")) ///
	prehead("{" "\def\sym#1{\ifmmode^{#1}\else\(^{#1}\)\fi}" "\begin{tabular}{@{}l@{}}" "\textit{A. Preparation score, and shares of food spending (\%)} \tabularnewline" "\begin{tabular}{l*{7}{c}}" "\toprule") ///
	posthead("\midrule") prefoot("\midrule") postfoot("%")

esttab t1p t2p t3p t4p t5p t6p t7p using "$tdir/what_moves/iv_time.tex", append fragment booktabs ///
	keep(D.real_income) varlabels(D.real_income "Placebo") ///
	b(a2) se(a2) star(* 0.10 ** 0.05 *** 0.01) ///
	nomtitles nonumbers collabels(none) noobs ///
	postfoot("\bottomrule" "\end{tabular} \tabularnewline[8pt]")

// ---------------------------------------------------- B. Cooking

// minutes of cooking per 1,000 kcal bought, all households
eststo t8: ivreghdfe FD.prep_min_1000kcal (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize prep_min_1000kcal [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t8p: ivreghdfe L2D.prep_min_1000kcal (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// minutes of cooking per 1,000 kcal bought, households of the same size
eststo t9: ivreghdfe FD.prep_min_1000kcal (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize prep_min_1000kcal [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t9p: ivreghdfe L2D.prep_min_1000kcal (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

// distinct ingredients per shopping trip, households of the same size
eststo t10: ivreghdfe FD.ing_per_trip (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
estadd scalar fs_F = e(widstat)
quietly summarize ing_per_trip [aw = projection_factor] if e(sample)
estadd scalar mean_y = r(mean)
eststo t10p: ivreghdfe L2D.ing_per_trip (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1 & same_size == 1, ///
	absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

esttab t8 t9 t10 using "$tdir/what_moves/iv_time.tex", append fragment booktabs ///
	keep(D.real_income) varlabels(D.real_income "Estimate") ///
	b(a2) se(a2) star(* 0.10 ** 0.05 *** 0.01) ///
	mgroups("Minutes of cooking per 1,000 kcal" "Distinct ingredients", pattern(1 0 1) ///
		prefix(\multicolumn{@span}{c}{) suffix(}) span erepeat(\cmidrule(lr){@span})) ///
	mlabels("All" "Same size" "per trip, same size") ///
	collabels(none) nonumbers ///
	stats(mean_y fs_F N, fmt(a3 %9.0fc %9.0fc) labels("Mean of the outcome" "First-stage F" "Household-years")) ///
	prehead("\textit{B. Cooking} \tabularnewline" "\begin{tabular}{l*{3}{c}}" "\toprule") ///
	posthead("\midrule") prefoot("\midrule") postfoot("%")

esttab t8p t9p t10p using "$tdir/what_moves/iv_time.tex", append fragment booktabs ///
	keep(D.real_income) varlabels(D.real_income "Placebo") ///
	b(a2) se(a2) star(* 0.10 ** 0.05 *** 0.01) ///
	nomtitles nonumbers collabels(none) noobs ///
	postfoot("\bottomrule" "\end{tabular}" "\end{tabular}" "}")


************* Num trips 
ivreghdfe n_trips (real_income=iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)


ivreghdfe f_n_trips (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, ///
    absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)

	
************* Prep time
cap gen f_prep_time = F.prep_time - prep_time
ivreghdfe f_prep_time (D.real_income=D.iv_income_fips) [pw = projection_factor] if main_sample == 1, absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)


************* Labor supply (hours worked, employment, by sex of head)
* Moved to analyze/labor_supply/4_build_labor_supply_regs.do

*------------------------------------------------------------
* Compliers
*------------------------------------------------------------

	
reghdfejl male_head_occupation  (real_income = iv_income_fips) [pw = projection_factor] if main_sample == 1, absorb(year_state hhid hh_size kids hh_comp) cluster(fips)
	
	
	
	
	
************* Forward Differences Setup
* Generate first differences for all outcomes
local diet_vars whole produce sugar_per_1000cal total_cals
local spend_vars spend_total spend_produce spend_high_sugar spend_soda spend_cookies spend_icecream spend_share_produce avg_spend_trip
local health_vars any_diabetes any_metabolic_disease cholesterol diabetes_type1 diabetes_type2 heart_disease hypertension obesity

foreach var in `diet_vars' `spend_vars' `health_vars' {
    cap gen f_`var' = F.`var' - `var'
}

************* Diet vars
local diet_vars whole produce sugar_per_1000cal total_cals
foreach var in `diet_vars' {
    eststo f_`var': ivreghdfe f_`var' (D.real_income=D.iv_income_fips) ///
        [pw = projection_factor] if main_sample == 1, ///
		absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
}
esttab f_whole f_produce f_sugar_per_1000cal f_total_cals, ///
    keep(D.real_income) compress ///
    b(3) p(3) ///
    star(* 0.10 ** 0.05 *** 0.01) ///
    title("FD-IV Results: Effect of Income on Diet") ///
    mtitles("whole" "produce" "sugar_per_1000cal" "total_cals")

************* Spend vars
local spend_vars spend_total spend_produce spend_high_sugar spend_soda spend_cookies spend_icecream spend_share_produce
foreach var in `spend_vars' {
    eststo f_`var': ivreghdfe f_`var' (D.real_income=D.iv_income_fips) ///
        [pw = projection_factor] if main_sample == 1, ///
		absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
}
esttab f_spend_total f_spend_produce f_spend_high_sugar f_spend_soda f_spend_cookies f_spend_icecream f_spend_share_produce, ///
    keep(D.real_income) compress ///
    b(3) p(3) ///
    star(* 0.10 ** 0.05 *** 0.01) ///
    title("FD-IV Results: Effect of Income on Spending") ///
    mtitles("spend_total" "spend_produce" "spend_high_sugar" "spend_soda" "spend_cookies" "spend_ice_cream" "spend_share_produce")

************* Health vars
local health_vars any_diabetes any_metabolic_disease cholesterol diabetes_type1 diabetes_type2 heart_disease hypertension obesity
foreach var in `health_vars' {
    eststo `var': ivreghdfe `var' (real_income=iv_income_fips) ///
        [pw = projection_factor] if main_sample == 1, ///
		absorb(year_state hhid hh_size kids avg_age_hh_head hh_comp) cluster(fips)
}
esttab any_diabetes any_metabolic_disease cholesterol diabetes_type1 diabetes_type2 heart_disease hypertension obesity, ///
    keep(real_income) compress ///
    b(3) p(3) ///
    star(* 0.10 ** 0.05 *** 0.01) ///
    title("FD-IV Results: Effect of Income on Health") ///
    mtitles("diabetes" "met_disease" "cholesterol" "diabetes_type1" "diabetes_type2" "heart_disease" "hypertension" "obesity")



		

	
// ============================================================================

// Construct an SSIV at zip-code level (ssiv_zip_year.dta is not on this machine: skipped instead of stopping the do-file)

capture confirm file "$idir/panel_dataset/ssiv_zip_year.dta"
if _rc == 0 {
	preserve 
	collapse (mean) z_hei_usda real_income [aw=projection_factor], by(zip_code year)

	merge 1:1 zip_code year using "$idir/panel_dataset/ssiv_zip_year.dta", ///
		keepusing(ssiv_income) ///
		keep(master match)

	ivreghdfe z_hei_usda (real_income=ssiv_income), ///
		absorb(year zip_code) robust

	restore 
}

	
	
// ============================================================================
// Check HI is correlated with disease

preserve 

collapse obesity n_dietary_conditions hypertension heart_disease diabetes_type1 diabetes_type2 cholesterol any_metabolic_disease z_hei_usda real_income avg_age_hh_head hh_comp [pw=projection_factor], by(hhid)

#delimit ; 
binscatter diabetes_type2 z_hei_usda, 
    n(50)
    msymbol(O)
    linetype(lfit)
    xtitle("Nutrition")
    ytitle("Type 2 Diabetes (any HH member)")
    savegraph("$fdir/corr_diab_hi.png")
    replace
;

binscatter obesity z_hei_usda, 
    n(50)
    msymbol(O)
    linetype(lfit)
    xtitle("Nutrition")
    ytitle("Obesity (any HH member)")
    savegraph("$fdir/corr_ob_hi.png")
    replace;
	
binscatter cholesterol z_hei_usda, 
    n(50)
    msymbol(O)
    linetype(lfit)
    xtitle("Nutrition")
    ytitle("Cholesterol (any HH member)")
    savegraph("$fdir/corr_chol_hi.png")
    replace;

binscatter any_metabolic_disease z_hei_usda, 
    n(50)
    msymbol(O)
    linetype(lfit)
    xtitle("Nutrition")
    ytitle("Any Metabolic Disease (any HH member)")
    savegraph("$fdir/corr_any_hi.png")
    replace;
	
	
binscatter obesity real_income, 
    n(40)
    msymbol(O)
    linetype(qfit)
    xtitle("HH income $1000s")
    ytitle("Obesity (any HH member)")
    savegraph("$fdir/corr_ob_inc.png")
    replace;
	
	
binscatter diabetes_type2 real_income, 
    n(40)
    msymbol(O)
	controls(avg_age_hh_head hh_comp)
    linetype(qfit)
    xtitle("HH income $1000s")
    ytitle("Type 2 Diabetes (any HH member)")
    savegraph("$fdir/corr_diab_inc.png")
    replace;
	
	
binscatter diabetes_type2 real_income, 
    n(40)
	controls(z_hei_usda)
    msymbol(O)
    linetype(qfit)
    xtitle("HH income $1000s (CONTROLLING FOR HI)")
    ytitle("Type 2 Diabetes (any HH member)")
    savegraph("$fdir/corr_diab_inc2.png")
    replace;
	
binscatter diabetes_type2 z_hei_usda, 
    n(40)
	controls(real_income)
    msymbol(O)
    linetype(qfit)
    xtitle("HH Nutrition (controlling for income)")
    ytitle("Type 2 Diabetes (any HH member)")
    savegraph("$fdir/corr_diab_hi2.png")
    replace;

	
binscatter z_hei_usda real_income, 
    n(50)
    msymbol(O)
    linetype(qfit)
    xtitle("HH income $1000s")
    ytitle("HH Nutrition")
    savegraph("$fdir/corr_inc_hi.png")
    replace;

#delimit cr

restore


	
	
	
	
	
	
	
	
	
	
	
	
	