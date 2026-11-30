// ============================================================================
// build_deck_exhibits.do -- the tables and figures of the talk decks (present/).
// Not used by the paper. One file since 2026-11-30, in place of the analysis
// part of build_hi.do, usda/build_usda_exhibits.do, full_hei/build_hei_exhibits.do,
// usda/build_usda_mechanisms_table.do and full_hei/build_hei_note_results.do:
// the same regressions on three outcomes.
//
// Data: final/final_reg_data.dta (analyze/hi/build_final_reg_data.do). The
// outcomes z_<index> (the index in standard deviations) and fz_<index> (its
// change from t to t+1), the changes f_inc and f_iv, and the sample flags come
// from that file. Nothing is redefined here.
//
// The three outcomes and the suffix of their files:
//   hi        simple index, Syndigo labels      (no suffix)
//   hi_usda   simple index, USDA labels         _usda
//   hei_usda  Healthy Eating Index, USDA labels _hei
//
// Sample: households that never change county (movers_f == 0), every age.
// Fixed effects of every regression except the OLS without controls
// (Anya 2026-11-30): year, household, household size, children, household
// composition, heads' average age. Projection weights; clustered on county.
//
// Outputs (Overleaf):
//   A. tabs/results<sfx>.tex            OLS, OLS with fixed effects, IV in first
//                                       differences, IV forward (main), pre-trend
//      tabs/results_robust<sfx>.tex     IV in levels; small-share households
//                                       (Syndigo and USDA only)
//   B. figs/baseline_inc<sfx>.png       forward IV by quartile of first-year income
//      figs/baseline_inc_blank.png      the same axes with nothing drawn (Syndigo)
//   C. figs/iv_binscatter<sfx>.png      forward IV and pre-trend as binned scatters
//   D. figs/corr_*.png, corr_*_usda.png health conditions against the index
//   E. tabs/expenditure.tex, tabs/expenditure_usda.tex, tabs/health.tex
//
// tabs/results.tex is also a slide table edited by hand (overlays and colors):
// after a run, restore the hand-made version with git if the older decks need it.
// ============================================================================

do "/Users/anyamarchenko/Documents/GitHub/nutrition_code/paths.do"
clear all
set more off
set graphics off

use "$gdir/final_reg_data.dta", clear

global FE "year hhid hh_size kids hh_comp avg_age_hh_head"

// quartile of the household's income in its first panel year
bysort hhid (year): gen baseline_income = real_income[1]
xtile inc_q = baseline_income [aw = projection_factor], nquantiles(4)

xtset hhid year
keep if movers_f == 0


// ============================================================================
// First-stage fitted values for the binned scatters (the same for every outcome)
// ============================================================================

// income change t-1 to t, predicted by the instrument
reghdfe D.real_income D.iv_income_fips [pw = projection_factor], absorb($FE) cluster(fips)
predict Dhat_income, xb
reghdfe Dhat_income [pw = projection_factor], absorb($FE) cluster(fips) resid
predict r_Dhat, resid

// income change t to t+1, predicted by the instrument (for the pre-trend)
reghdfe f_inc f_iv [pw = projection_factor], absorb($FE) cluster(fips)
predict fhat_income, xb
reghdfe fhat_income [pw = projection_factor], absorb($FE) cluster(fips) resid
predict r_fhat, resid


// ============================================================================
// A, B, C: one pass per outcome
// ============================================================================

foreach v in hi hi_usda hei_usda {

	if "`v'" == "hi" {
		local sfx   ""
		local name  ""
	}
	if "`v'" == "hi_usda" {
		local sfx   "_usda"
		local name  " (USDA)"
	}
	if "`v'" == "hei_usda" {
		local sfx   "_hei"
		local name  " (Full HEI)"
	}

	// ------------------------------------------------------------ A. tables
	eststo clear

	// (1) OLS, no controls
	eststo m1: reghdfe z_`v' real_income [pw = projection_factor], ///
		noabsorb cluster(fips)

	// (2) OLS with the fixed effects
	eststo m2: reghdfe z_`v' real_income [pw = projection_factor], ///
		absorb($FE) cluster(fips)

	// (4) IV in levels
	eststo m4: ivreghdfe z_`v' (real_income = iv_income_fips) [pw = projection_factor], ///
		absorb($FE) cluster(fips)

	// (5) IV in levels, households whose group is under 25% of their ZIP code's weight
	eststo m5: ivreghdfe z_`v' (real_income = iv_income_zip) [pw = projection_factor] ///
		if cell_zip_share < 0.25, ///
		absorb($FE) cluster(fips)

	// (6) IV in first differences: outcome t-1 to t on income t-1 to t
	eststo m6: ivreghdfe D.z_`v' (D.real_income = D.iv_income_fips) [pw = projection_factor], ///
		absorb($FE) cluster(fips)

	// (7) IV forward, the main regression: outcome t to t+1 on income t-1 to t
	eststo m7: ivreghdfe fz_`v' (D.real_income = D.iv_income_fips) [pw = projection_factor], ///
		absorb($FE) cluster(fips)
	local beta_overall = _b[D.real_income]

	// (8) Pre-trend: outcome t-1 to t on income t to t+1
	eststo m8: ivreghdfe D.z_`v' (f_inc = f_iv) [pw = projection_factor], ///
		absorb($FE) cluster(fips)

	esttab m1 m2 m6 m7 m8 using "$tdir/results`sfx'.tex", ///
		replace booktabs label ///
		b(3) se(3) ///
		star(* 0.10 ** 0.05 *** 0.01) ///
		mtitles("OLS" "OLS+HHFE" "First Diff" "Fwd Diff" "Pre-trends") ///
		keep(real_income D.real_income f_inc) ///
		varlabels(real_income "Income (t)" D.real_income "Income (t-1)" f_inc "Income (t+1)") ///
		stats(N r2, fmt(%9.0fc %9.4f) labels("N" "R-squared")) ///
		nonotes

	if "`v'" != "hei_usda" {
		esttab m4 m5 using "$tdir/results_robust`sfx'.tex", ///
			replace booktabs label ///
			b(3) se(3) ///
			star(* 0.10 ** 0.05 *** 0.01) ///
			mtitles("2SLS" "2SLS Small Share") ///
			keep(real_income) ///
			varlabels(real_income "Income (t)") ///
			stats(N r2, fmt(%9.0fc %9.4f) labels("N" "R-squared")) ///
			nonotes
	}

	// the Syndigo slide table labels its row m_t (the notation of the slides)
	if "`v'" == "hi" {
		filefilter "$tdir/results_robust.tex" "$tdir/results_robust_tmp.tex", from("Income (t)") to("\$m_t\$") replace
		copy "$tdir/results_robust_tmp.tex" "$tdir/results_robust.tex", replace
		erase "$tdir/results_robust_tmp.tex"
	}

	// the forward IV and the pre-trend of the three outcomes, printed side by side at the end
	estimates restore m7
	estimates store fwd_`v'
	estimates restore m8
	estimates store pre_`v'

	// ------------------------------------- B. forward IV by income quartile
	forvalues q = 1/4 {
		ivreghdfe fz_`v' (D.real_income = D.iv_income_fips) [pw = projection_factor] ///
			if inc_q == `q', ///
			absorb($FE) cluster(fips)
		estimates store q`q'
	}

	set graphics on
	coefplot q1 q2 q3 q4, keep(D.real_income) ///
		rename(D.real_income = " ") ///
		xtitle("Income quartile", size(medlarge)) ytitle("IV effect on Nutrition (std. dev. per $10k)", size(medlarge)) ///
		title("Effect of Income on Nutrition by Baseline Income`name'") ///
		vertical yline(0, lcolor(gray) lpattern(solid)) ciopts(recast(rcap) lwidth(medthick)) ///
		p1(mcolor(navy) ciopts(recast(rcap) lwidth(medthick) lcolor(navy))) ///
		p2(mcolor(maroon) ciopts(recast(rcap) lwidth(medthick) lcolor(maroon))) ///
		p3(mcolor("252 141 89") ciopts(recast(rcap) lwidth(medthick) lcolor("252 141 89"))) ///
		p4(mcolor(gs8) ciopts(recast(rcap) lwidth(medthick) lcolor(gs8))) ///
		yline(`beta_overall', lcolor(black) lpattern(shortdash) lwidth(medthick)) legend(off) ///
		text(`=`beta_overall' + .015' .57 "Overall", color(black) size(medlarge)) ///
		xlabel(.7 "Q1 (Lowest)" .9 "Q2" 1.1 "Q3" 1.3 "Q4 (Highest)", labsize(medlarge)) ///
		ylabel(, labsize(medlarge))
	graph export "$fdir/baseline_inc`sfx'.png", replace width(2400)

	// the same axes with nothing drawn, for the slide before the result (Syndigo deck only)
	if "`v'" == "hi" {
		coefplot q1 q2 q3 q4, keep(D.real_income) ///
			rename(D.real_income = " ") ///
			xtitle("Income quartile", size(medlarge)) ytitle("IV effect on Nutrition (std. dev. per $10k)", size(medlarge)) ///
			title("Effect of Income on Nutrition by Baseline Income") ///
			vertical yline(0, lcolor(gray) lpattern(solid)) ///
			yline(`beta_overall', lcolor(black) lpattern(shortdash) lwidth(medthick)) legend(off) ///
			text(`=`beta_overall' + .015' .57 "Overall", color(black) size(medlarge)) ///
			xlabel(.7 "Q1 (Lowest)" .9 "Q2" 1.1 "Q3" 1.3 "Q4 (Highest)", labsize(medlarge)) ///
			ylabel(, labsize(medlarge)) ///
			mcolor(white) mlcolor(white) ciopts(recast(rcap) lwidth(medthick) lcolor(white))
		graph export "$fdir/baseline_inc_blank.png", replace width(2400)
	}

	// ------------------------------------------------- C. binned scatters
	// binscatter cannot absorb the fixed effects, so they are taken out first
	cap drop r_fz r_dz
	reghdfe fz_`v' [pw = projection_factor], absorb($FE) cluster(fips) resid
	predict r_fz, resid
	reghdfe D.z_`v' [pw = projection_factor], absorb($FE) cluster(fips) resid
	predict r_dz, resid

	binscatter r_fz r_Dhat [aw = projection_factor], ///
		nquantiles(15) ///
		xtitle("{&Delta} Instrumented Income Year Prior", size(medlarge)) ///
		ytitle("{&Delta} Nutrition Year After`name'", size(medlarge)) ///
		title("Forward Difference", size(large)) ///
		xlabel(, labsize(medlarge)) ylabel(, labsize(medlarge)) ///
		lcolor(navy) mcolor(navy) ///
		name(g1, replace)

	binscatter r_dz r_fhat [aw = projection_factor], ///
		nquantiles(15) ///
		xtitle("{&Delta} Instrumented Income Year After", size(medlarge)) ///
		ytitle("{&Delta} Nutrition Year Prior`name'", size(medlarge)) ///
		title("Pre-trend", size(large)) ///
		xlabel(, labsize(medlarge)) ylabel(, labsize(medlarge)) ///
		lcolor(maroon) mcolor(maroon) ///
		name(g2, replace)

	graph combine g1 g2, cols(2) ycommon xsize(7) ysize(3.5)
	graph export "$fdir/iv_binscatter`sfx'.png", replace width(2400)
	set graphics off
}

// the forward IV and the pre-trend of the three outcomes (printed; the numbers of notes/hei_simple_vs_full.tex)
esttab fwd_hi fwd_hi_usda fwd_hei_usda pre_hi pre_hi_usda pre_hei_usda, ///
	keep(D.real_income f_inc) b(4) se(4) ///
	star(* 0.10 ** 0.05 *** 0.01) ///
	mtitles("Fwd simple-Syn" "Fwd simple-USDA" "Fwd HEI" "Pre simple-Syn" "Pre simple-USDA" "Pre HEI") ///
	stats(N, fmt(%9.0fc) labels("N"))


// ============================================================================
// E. Mechanisms: the forward IV on spending, parts of the diet and health
// ============================================================================

// ---------------------------------------------- tabs/expenditure.tex (Syndigo)
eststo clear
foreach var in spend_total spend_high_sugar spend_share_produce total_cals sugar_per_1000cal {
	quietly eststo f_`var': ivreghdfe f_`var' (D.real_income = D.iv_income_fips) ///
		[pw = projection_factor], ///
		absorb($FE) cluster(fips)
	quietly summarize f_`var' if e(sample)
	estadd scalar mean_y = r(mean): f_`var'
}

esttab f_spend_total f_spend_high_sugar f_spend_share_produce f_total_cals f_sugar_per_1000cal ///
	using "$tdir/expenditure.tex", replace ///
	keep(D.real_income) varlabels(D.real_income " ") ///
	b(3) se(3) ///
	star(* 0.10 ** 0.05 *** 0.01) ///
	mlabels("Total" "High sugar" "Produce share" "Calories" "Sugar density") ///
	mgroups("Expenditure (\\\$s per year)" "Nutrition Components", pattern(1 0 0 1 0) ///
		prefix(\multicolumn{@span}{c}{) suffix(}) ///
		span erepeat(\cmidrule(lr){@span})) ///
	collabels(none) ///
	booktabs ///
	stats(mean_y N, fmt(%9.2fc %9.0fc) labels("Mean outcome" "N")) ///
	nonotes

// -------------------------------------------------- tabs/health.tex
// the health condition three years later on the income change
eststo clear
foreach var in any_metabolic_disease hypertension obesity cholesterol {
	eststo `var': ivreghdfe F3.`var' (D.real_income = D.iv_income_fips) [pw = projection_factor], ///
		absorb($FE) cluster(fips)
	quietly summarize `var' if e(sample)
	estadd scalar mean_y = r(mean): `var'
}

esttab any_metabolic_disease hypertension obesity cholesterol ///
	using "$tdir/health.tex", replace ///
	keep(D.real_income) varlabels(D.real_income " ") ///
	b(3) se(3) ///
	star(* 0.10 ** 0.05 *** 0.01) ///
	mlabels("Any Metabolic Disease" "Hypertension" "Obesity" "High Cholesterol") ///
	collabels(none) ///
	booktabs ///
	stats(mean_y N, fmt(%9.3fc %9.0fc) labels("Mean outcome" "N")) ///
	nonotes

// ---------------------------------------- tabs/expenditure_usda.tex (USDA)
// Written line by line so that each column has its own number format. "Mean
// outcome" is the level of the outcome in the regression sample; "Effect, % of
// mean" = 100 x estimate / mean. Sodium in mg per 1,000 kcal, produce share in
// percent of spending.
gen sodium_mg_1000cal_usda = 1000 * sodium_per_1000cal_usda
gen produce_pct            = 100 * spend_share_produce
gen f_sodium_mg_1000cal_usda = F.sodium_mg_1000cal_usda - sodium_mg_1000cal_usda
gen f_produce_pct            = F.produce_pct - produce_pct

local i = 0
foreach var in spend_total spend_high_sugar_usda produce_pct total_cals_usda sugar_per_1000cal_usda sodium_mg_1000cal_usda {
	local ++i
	quietly ivreghdfe f_`var' (D.real_income = D.iv_income_fips) ///
		[pw = projection_factor], ///
		absorb($FE) cluster(fips)
	local b`i'  = _b[D.real_income]
	local se`i' = _se[D.real_income]
	local p`i'  = 2 * normal(-abs(`b`i'' / `se`i''))
	local n`i'  = e(N)
	quietly summarize `var' [aw = projection_factor] if e(sample)
	local m`i'   = r(mean)
	local pct`i' = 100 * `b`i'' / `m`i''
	di "`var': b=`b`i'' se=`se`i'' p=`p`i'' mean=`m`i'' pct=`pct`i'' N=`n`i''"
}

// number formats by column: spending 1 decimal, produce share 2 significant
// digits, calories no decimals, sugar 2 decimals, sodium 1 decimal
local decb  = max(0, 1 - floor(log10(abs(`b3'))))
local decse = max(0, 1 - floor(log10(abs(`se3'))))
local dec3  = max(`decb', `decse')
local fmt1 "%12.1f"
local fmt2 "%12.1f"
local fmt3 "%12.`dec3'f"
local fmt4 "%12.0fc"
local fmt5 "%12.2f"
local fmt6 "%12.1f"
local mfmt1 "%12.0fc"
local mfmt2 "%12.0fc"
local mfmt3 "%12.1f"
local mfmt4 "%12.0fc"
local mfmt5 "%12.1f"
local mfmt6 "%12.0fc"

forvalues i = 1/6 {
	local bs`i'  : di `fmt`i'' `b`i''
	local bs`i'  = strtrim("`bs`i''")
	local ses`i' : di `fmt`i'' `se`i''
	local ses`i' = strtrim("`ses`i''")
	local ms`i'  : di `mfmt`i'' `m`i''
	local ms`i'  = strtrim("`ms`i''")
	local ns`i'  : di %12.0fc `n`i''
	local ns`i'  = strtrim("`ns`i''")
	local ps`i'  : di %12.2f `pct`i''
	local ps`i'  = strtrim("`ps`i''")
	local st`i'  = cond(`p`i'' < .01, "\sym{***}", ///
	               cond(`p`i'' < .05, "\sym{**}",  ///
	               cond(`p`i'' < .10, "\sym{*}", "")))
}

file open fh using "$tdir/expenditure_usda.tex", write replace text
file write fh "{" _n
file write fh "\def\sym#1{\ifmmode^{#1}\else\(^{#1}\)\fi}" _n
file write fh "\begin{tabular}{l*{6}{c}}" _n
file write fh "\toprule" _n
file write fh "            &\multicolumn{3}{c}{Expenditure}&\multicolumn{3}{c}{Nutrition components}\\\cmidrule(lr){2-4}\cmidrule(lr){5-7}" _n
file write fh "            &\multicolumn{1}{c}{(1)}&\multicolumn{1}{c}{(2)}&\multicolumn{1}{c}{(3)}&\multicolumn{1}{c}{(4)}&\multicolumn{1}{c}{(5)}&\multicolumn{1}{c}{(6)}\\" _n
file write fh "            &Total&High sugar&Produce share&Calories&Sugar density&Sodium density\\" _n
file write fh "            &(\\$/year)&(\\$/year)&(\% of spend)&(kcal/year)&(g/1{,}000 kcal)&(mg/1{,}000 kcal)\\" _n
file write fh "\midrule" _n
file write fh "\(m_t\)&`bs1'`st1'&`bs2'`st2'&`bs3'`st3'&`bs4'`st4'&`bs5'`st5'&`bs6'`st6'\\" _n
file write fh "            &(`ses1')&(`ses2')&(`ses3')&(`ses4')&(`ses5')&(`ses6')\\" _n
file write fh "\midrule" _n
file write fh "Effect, \% of mean&`ps1'\%&`ps2'\%&`ps3'\%&`ps4'\%&`ps5'\%&`ps6'\%\\" _n
file write fh "Mean outcome&`ms1'&`ms2'&`ms3'&`ms4'&`ms5'&`ms6'\\" _n
file write fh "N&`ns1'&`ns2'&`ns3'&`ns4'&`ns5'&`ns6'\\" _n
file write fh "\bottomrule" _n
file write fh "\end{tabular}" _n
file write fh "}" _n
file close fh


// ============================================================================
// D. Health conditions against the index, one point per household
// (means over the household's years, projection-weighted)
// ============================================================================

collapse obesity diabetes_type2 cholesterol any_metabolic_disease ///
	z_hi z_hi_usda real_income avg_age_hh_head hh_comp [pw = projection_factor], by(hhid)

set graphics on
foreach v in hi hi_usda {
	local sfx  = cond("`v'" == "hi", "", "_usda")
	local name = cond("`v'" == "hi", "", " (USDA)")

	binscatter diabetes_type2 z_`v', n(50) msymbol(O) linetype(lfit) ///
		xtitle("Nutrition`name'") ytitle("Type 2 Diabetes (any HH member)") ///
		savegraph("$fdir/corr_diab_hi`sfx'.png") replace

	binscatter obesity z_`v', n(50) msymbol(O) linetype(lfit) ///
		xtitle("Nutrition`name'") ytitle("Obesity (any HH member)") ///
		savegraph("$fdir/corr_ob_hi`sfx'.png") replace

	binscatter cholesterol z_`v', n(50) msymbol(O) linetype(lfit) ///
		xtitle("Nutrition`name'") ytitle("Cholesterol (any HH member)") ///
		savegraph("$fdir/corr_chol_hi`sfx'.png") replace

	binscatter any_metabolic_disease z_`v', n(50) msymbol(O) linetype(lfit) ///
		xtitle("Nutrition`name'") ytitle("Any Metabolic Disease (any HH member)") ///
		savegraph("$fdir/corr_any_hi`sfx'.png") replace

	binscatter diabetes_type2 z_`v', n(40) controls(real_income) msymbol(O) linetype(qfit) ///
		xtitle("HH Nutrition`name' (controlling for income)") ytitle("Type 2 Diabetes (any HH member)") ///
		savegraph("$fdir/corr_diab_hi2`sfx'.png") replace

	binscatter z_`v' real_income, n(50) msymbol(O) linetype(qfit) ///
		xtitle("HH income (10,000 dollars)") ytitle("HH Nutrition`name'") ///
		savegraph("$fdir/corr_inc_hi`sfx'.png") replace
}

// the three figures against income (no index on the y axis)
binscatter obesity real_income, n(40) msymbol(O) linetype(qfit) ///
	xtitle("HH income (10,000 dollars)") ytitle("Obesity (any HH member)") ///
	savegraph("$fdir/corr_ob_inc.png") replace

binscatter diabetes_type2 real_income, n(40) msymbol(O) controls(avg_age_hh_head hh_comp) linetype(qfit) ///
	xtitle("HH income (10,000 dollars)") ytitle("Type 2 Diabetes (any HH member)") ///
	savegraph("$fdir/corr_diab_inc.png") replace

binscatter diabetes_type2 real_income, n(40) controls(z_hi) msymbol(O) linetype(qfit) ///
	xtitle("HH income (10,000 dollars, controlling for nutrition)") ytitle("Type 2 Diabetes (any HH member)") ///
	savegraph("$fdir/corr_diab_inc2.png") replace

di "build_deck_exhibits.do complete"
