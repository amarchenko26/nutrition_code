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
//   (5) the ultra-processed share of calories on the income gap
//   (6) the ultra-processed share on the ultra-processed gap between the occupations
//
// Data: interim/movers/movers_events_panel.dta (1_build_occupation_movers_panel.py,
// built from final/final_reg_data.dta).
// (1) and (2): households with exactly one occupation change (single == 1),
// every age, moves into and out of not employed included, so the household
// fixed effect is the fixed effect of the move.
// (3) and (4): main_sample (non-movers, employed at t-1, heads under 60), every
// move between two employed occupations, stacked, with a fixed effect per move.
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
	[pw = projection_factor] if single == 1, ///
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
	[pw = projection_factor] if single == 1, ///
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


// ############################################################################
// ULTRA-PROCESSED SHARE OF CALORIES (Anya 2026-12-02)
//
// The two movers figures of the deck with the ultra-processed share in place
// of the HEI. upf_share is the percent of the household's calories that come
// from ultra-processed food.
// ############################################################################


// ============================================================================
// (5) Ultra-processed share on the income gap
// The same regression as (2). The dd_ coefficient of a year is the change in
// the ultra-processed share, in percentage points, per $10,000 of the
// occupation income gap, relative to the year before the move.
// ============================================================================

reghdfe upf_share ///
	dd_m7 dd_m6 dd_m5 dd_m4 dd_m3 dd_m2 dd_m1 dd_p0 dd_p1 dd_p2 dd_p3 dd_p4 dd_p5 dd_p6 dd_p7 ///
	d_m7 d_m6 d_m5 d_m4 d_m3 d_m2 d_p0 d_p1 d_p2 d_p3 d_p4 d_p5 d_p6 d_p7 ///
	[pw = projection_factor] if single == 1, ///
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
	title("Ultra-processed share of calories", size(vlarge)) ///
	xtitle("Year relative to the move", size(large)) ///
	ytitle("Points per 10,000 dollars of the gap", size(large)) ///
	xlabel(, labsize(large)) ylabel(, labsize(large)) ///
	name(g_upf, replace)

// own income (regression (1)) and the ultra-processed share side by side
graph combine g_income g_upf, cols(2) xsize(12) ysize(5)
graph export "$fdir/movers/event_study_one_move_upf.png", replace width(2400)


// ============================================================================
// (6) Ultra-processed share on the ultra-processed gap between the occupations
// The gap is now the average ultra-processed share of the destination
// occupation minus the average of the origin occupation (delta_upf_share).
// The du_ coefficient of a year is the share of that gap that the household's
// own ultra-processed share has moved by, relative to the year before the move.
// Every move between two employed occupations, every age, stacked, with a
// fixed effect per move as in (3) and (4).
// ============================================================================

// each dummy times the ultra-processed gap between the two occupations (points)
gen du_m7 = d_m7 * delta_upf_share
gen du_m6 = d_m6 * delta_upf_share
gen du_m5 = d_m5 * delta_upf_share
gen du_m4 = d_m4 * delta_upf_share
gen du_m3 = d_m3 * delta_upf_share
gen du_m2 = d_m2 * delta_upf_share
gen du_m1 = 0     // the year before the move: the comparison year, drawn at zero in the figure
gen du_p0 = d_p0 * delta_upf_share
gen du_p1 = d_p1 * delta_upf_share
gen du_p2 = d_p2 * delta_upf_share
gen du_p3 = d_p3 * delta_upf_share
gen du_p4 = d_p4 * delta_upf_share
gen du_p5 = d_p5 * delta_upf_share
gen du_p6 = d_p6 * delta_upf_share
gen du_p7 = d_p7 * delta_upf_share

reghdfe upf_share ///
	du_m7 du_m6 du_m5 du_m4 du_m3 du_m2 du_m1 du_p0 du_p1 du_p2 du_p3 du_p4 du_p5 du_p6 du_p7 ///
	d_m7 d_m6 d_m5 d_m4 d_m3 d_m2 d_p0 d_p1 d_p2 d_p3 d_p4 d_p5 d_p6 d_p7 ///
	[pw = projection_factor] if emp2emp == 1, ///
	absorb($FE_all) cluster(hhid)

// average over years 1 to 3 after the move
lincom (du_p1 + du_p2 + du_p3) / 3
// average over years 2 to 4 before the move (should be zero)
lincom (du_m4 + du_m3 + du_m2) / 3

// figure: the coefficient of each year relative to the move, with 95% intervals
// (0 = the household keeps its own ultra-processed share, 1 = it takes the share of the new occupation)
coefplot, keep(du_m7 du_m6 du_m5 du_m4 du_m3 du_m2 du_m1 du_p0 du_p1 du_p2 du_p3 du_p4 du_p5 du_p6 du_p7) omitted vertical ///
	coeflabels(du_m7 = "-7" du_m6 = "-6" du_m5 = "-5" du_m4 = "-4" du_m3 = "-3" du_m2 = "-2" du_m1 = "-1" ///
	du_p0 = "0" du_p1 = "1" du_p2 = "2" du_p3 = "3" du_p4 = "4" du_p5 = "5" du_p6 = "6" du_p7 = "7") ///
	yline(0, lcolor(gray)) yline(1, lcolor(gray) lpattern(dash)) xline(7.5, lcolor(gray) lpattern(dash)) ///
	mcolor(navy) msize(large) ciopts(recast(rcap) lcolor(navy) lwidth(medthick)) ///
	title("Moves between employed occupations", size(vlarge)) ///
	xtitle("Year relative to the move", size(large)) ///
	ytitle("Share of the ultra-processed gap closed", size(large)) ///
	xlabel(, labsize(large)) ylabel(-0.5(0.5)1, labsize(large)) ///
	xsize(9) ysize(5.8)
graph export "$fdir/movers/event_study_upf_emp.png", replace width(2400)
