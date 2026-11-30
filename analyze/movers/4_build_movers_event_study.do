// ============================================================================
// 4_build_movers_event_study.do -- what happens to a household's income and to
// its HEI when it moves from one occupation to another (Anya 2026-11-30).
//
// Design of Finkelstein, Gentzkow and Williams (2016), with occupations as the
// places. The gap of a move is the average income of the destination occupation
// minus the average income of the origin occupation, in $10,000
// (delta_real_income). It is one number per move.
//
//   (1) the household's own income on the income gap
//   (2) the household's HEI on the income gap
//
// Data: interim/movers/movers_events_panel.dta (1_build_occupation_movers_panel.py,
// built from final/final_reg_data.dta).
// Sample: main_sample (non-movers, employed at t-1, heads under 60), moves
// between two employed occupations.
// (1) and (2): households with exactly one move, so the household fixed effect
// is the fixed effect of the move. (3) and (4): every move, stacked, with a
// fixed effect per move.
// Fixed effects: household, state-by-year, household size, children, heads'
// average age, household composition. Projection weights; clustered on household.
// ============================================================================

do "/Users/anyamarchenko/Documents/GitHub/nutrition_code/paths.do"
clear all
set more off
set graphics on

use "$idir/movers/movers_events_panel.dta", clear

global FE "hhid year_state hh_size kids avg_age_hh_head hh_comp"

// r = year relative to the move, binned at -7 and +7
gen rb = max(-7, min(7, r))

// one dummy per relative year (r = -1 left out: every estimate is relative to the year before the move)
gen d_m7 = (rb == -7)
gen d_m6 = (rb == -6)
gen d_m5 = (rb == -5)
gen d_m4 = (rb == -4)
gen d_m3 = (rb == -3)
gen d_m2 = (rb == -2)
gen d_p0 = (rb == 0)
gen d_p1 = (rb == 1)
gen d_p2 = (rb == 2)
gen d_p3 = (rb == 3)
gen d_p4 = (rb == 4)
gen d_p5 = (rb == 5)
gen d_p6 = (rb == 6)
gen d_p7 = (rb == 7)

// each dummy times the income gap between the two occupations ($10,000)
gen dd_m7 = d_m7 * delta_real_income
gen dd_m6 = d_m6 * delta_real_income
gen dd_m5 = d_m5 * delta_real_income
gen dd_m4 = d_m4 * delta_real_income
gen dd_m3 = d_m3 * delta_real_income
gen dd_m2 = d_m2 * delta_real_income
gen dd_m1 = 0     // the year before the move: the comparison year, drawn at zero in the figures
gen dd_p0 = d_p0 * delta_real_income
gen dd_p1 = d_p1 * delta_real_income
gen dd_p2 = d_p2 * delta_real_income
gen dd_p3 = d_p3 * delta_real_income
gen dd_p4 = d_p4 * delta_real_income
gen dd_p5 = d_p5 * delta_real_income
gen dd_p6 = d_p6 * delta_real_income
gen dd_p7 = d_p7 * delta_real_income


// ============================================================================
// (1) Own income on the income gap
// real_income is the household's own income in $10,000. The dd_ coefficient of
// a year is the share of the occupation income gap that the household's own
// income has moved by, relative to the year before the move.
// ============================================================================

reghdfe real_income ///
	dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7 ///
	d_m7 d_m6 d_m5 d_m4 d_m3 d_m2 d_p0 d_p1 d_p2 d_p3 d_p4 d_p5 d_p6 d_p7 ///
	[pw = projection_factor] if main_sample == 1 & emp2emp == 1 & single == 1, ///
	absorb($FE) cluster(hhid)

// average over years 1 to 3 after the move
lincom (dd_p1 + dd_p2 + dd_p3) / 3
// average over years 2 to 4 before the move (should be zero)
lincom (dd_m4 + dd_m3 + dd_m2) / 3

// figure: the coefficient of each year relative to the move, with 95% intervals
coefplot, keep(dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7) omitted vertical ///
	coeflabels(dd_m7 = "-7" dd_m6 = "-6" dd_m5 = "-5" dd_m4 = "-4" dd_m3 = "-3" dd_m2 = "-2" dd_m1 = "-1" ///
	dd_p0 = "0" dd_p1 = "1" dd_p2 = "2" dd_p3 = "3" dd_p4 = "4" dd_p5 = "5" dd_p6 = "6" dd_p7 = "7") ///
	yline(0, lcolor(gray)) xline(7.5, lcolor(gray) lpattern(dash)) ///
	mcolor(navy) msize(large) ciopts(recast(rcap) lcolor(navy) lwidth(medthick)) ///
	title("Own income", size(vlarge)) ///
	xtitle("Year relative to the move", size(large)) ///
	ytitle("Own income per dollar of the gap", size(large)) ///
	xlabel(, labsize(large)) ylabel(, labsize(large)) ///
	name(g_income, replace)


// ============================================================================
// (2) HEI on the income gap
// z_hei_usda is the household's HEI in standard deviations. The dd_ coefficient
// of a year is the change in HEI per $10,000 of the occupation income gap,
// relative to the year before the move.
// ============================================================================

reghdfe z_hei_usda ///
	dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7 ///
	d_m7 d_m6 d_m5 d_m4 d_m3 d_m2 d_p0 d_p1 d_p2 d_p3 d_p4 d_p5 d_p6 d_p7 ///
	[pw = projection_factor] if main_sample == 1 & emp2emp == 1 & single == 1, ///
	absorb($FE) cluster(hhid)

// average over years 1 to 3 after the move
lincom (dd_p1 + dd_p2 + dd_p3) / 3
// average over years 2 to 4 before the move (should be zero)
lincom (dd_m4 + dd_m3 + dd_m2) / 3

// figure: the coefficient of each year relative to the move, with 95% intervals
coefplot, keep(dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7) omitted vertical ///
	coeflabels(dd_m7 = "-7" dd_m6 = "-6" dd_m5 = "-5" dd_m4 = "-4" dd_m3 = "-3" dd_m2 = "-2" dd_m1 = "-1" ///
	dd_p0 = "0" dd_p1 = "1" dd_p2 = "2" dd_p3 = "3" dd_p4 = "4" dd_p5 = "5" dd_p6 = "6" dd_p7 = "7") ///
	yline(0, lcolor(gray)) xline(7.5, lcolor(gray) lpattern(dash)) ///
	mcolor(maroon) msize(large) ciopts(recast(rcap) lcolor(maroon) lwidth(medthick)) ///
	title("HEI", size(vlarge)) ///
	xtitle("Year relative to the move", size(large)) ///
	ytitle("HEI (SD) per 10,000 dollars of the gap", size(large)) ///
	xlabel(, labsize(large)) ylabel(, labsize(large)) ///
	name(g_hei, replace)

// the two panels side by side
graph combine g_income g_hei, cols(2) xsize(12) ysize(5)
graph export "$fdir/movers/event_study_one_move.png", replace width(2400)


// ############################################################################
// ALL MOVES, STACKED
//
// The same two regressions on every move between two employed occupations,
// not only on households with one move. A household with two moves is in the
// data twice, once per move, each time with the years around that move. So the
// fixed effect is the move (event_id) in place of the household: each move is
// compared with the same household's years just before that move.
// ############################################################################

global FE_all "event_id year_state hh_size kids avg_age_hh_head hh_comp"


// ============================================================================
// (3) Own income on the income gap, all moves
// ============================================================================

reghdfe real_income ///
	dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7 ///
	d_m7 d_m6 d_m5 d_m4 d_m3 d_m2 d_p0 d_p1 d_p2 d_p3 d_p4 d_p5 d_p6 d_p7 ///
	[pw = projection_factor] if main_sample == 1 & emp2emp == 1, ///
	absorb($FE_all) cluster(hhid)

// average over years 1 to 3 after the move
lincom (dd_p1 + dd_p2 + dd_p3) / 3
// average over years 2 to 4 before the move (should be zero)
lincom (dd_m4 + dd_m3 + dd_m2) / 3

// figure: the coefficient of each year relative to the move, with 95% intervals
coefplot, keep(dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7) omitted vertical ///
	coeflabels(dd_m7 = "-7" dd_m6 = "-6" dd_m5 = "-5" dd_m4 = "-4" dd_m3 = "-3" dd_m2 = "-2" dd_m1 = "-1" ///
	dd_p0 = "0" dd_p1 = "1" dd_p2 = "2" dd_p3 = "3" dd_p4 = "4" dd_p5 = "5" dd_p6 = "6" dd_p7 = "7") ///
	yline(0, lcolor(gray)) xline(7.5, lcolor(gray) lpattern(dash)) ///
	mcolor(navy) msize(large) ciopts(recast(rcap) lcolor(navy) lwidth(medthick)) ///
	title("Own income", size(vlarge)) ///
	xtitle("Year relative to the move", size(large)) ///
	ytitle("Own income per dollar of the gap", size(large)) ///
	xlabel(, labsize(large)) ylabel(, labsize(large)) ///
	name(g_income_all, replace)


// ============================================================================
// (4) HEI on the income gap, all moves
// ============================================================================

reghdfe z_hei_usda ///
	dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7 ///
	d_m7 d_m6 d_m5 d_m4 d_m3 d_m2 d_p0 d_p1 d_p2 d_p3 d_p4 d_p5 d_p6 d_p7 ///
	[pw = projection_factor] if main_sample == 1 & emp2emp == 1, ///
	absorb($FE_all) cluster(hhid)

// average over years 1 to 3 after the move
lincom (dd_p1 + dd_p2 + dd_p3) / 3
// average over years 2 to 4 before the move (should be zero)
lincom (dd_m4 + dd_m3 + dd_m2) / 3

// figure: the coefficient of each year relative to the move, with 95% intervals
coefplot, keep(dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7) omitted vertical ///
	coeflabels(dd_m7 = "-7" dd_m6 = "-6" dd_m5 = "-5" dd_m4 = "-4" dd_m3 = "-3" dd_m2 = "-2" dd_m1 = "-1" ///
	dd_p0 = "0" dd_p1 = "1" dd_p2 = "2" dd_p3 = "3" dd_p4 = "4" dd_p5 = "5" dd_p6 = "6" dd_p7 = "7") ///
	yline(0, lcolor(gray)) xline(7.5, lcolor(gray) lpattern(dash)) ///
	mcolor(maroon) msize(large) ciopts(recast(rcap) lcolor(maroon) lwidth(medthick)) ///
	title("HEI", size(vlarge)) ///
	xtitle("Year relative to the move", size(large)) ///
	ytitle("HEI (SD) per 10,000 dollars of the gap", size(large)) ///
	xlabel(, labsize(large)) ylabel(, labsize(large)) ///
	name(g_hei_all, replace)

// the two panels side by side
graph combine g_income_all g_hei_all, cols(2) xsize(12) ysize(5)
graph export "$fdir/movers/event_study_all_moves.png", replace width(2400)

