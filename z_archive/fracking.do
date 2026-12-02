// fips — 5-digit county FIPS (already padded)
// year — 2004–2012 in sample
// newvalue_capita — new fracking production value per capita ($billions) — this is exactly what Figure 2 maps (cumulative 2004–2012 max = 2.83, matches the legend)
// newvalue_capita_ins — Feyrer's own instrument for newvalue_capita (national oil/gas price shocks × baseline production potential)
// pop0 — base population
// industry 
// employment




// ============================================================================
// Do a fracking analysis 
// The dependent variable, Δ Yit, is the one year change in annual income (or the one year change in employment) divided by the one year lag of total employment.
// We control for geography fixed effects (county, commuting zone, or state where appropriate), αi, and year fixed effects, ωt. In order to deal with the potential for dynamic effects, we also include the one-year lag of new production as an additional control.
// Our solution to this problem is to scale production and our outcome variables by one year lagged employment.


do "/Users/anyamarchenko/Documents/GitHub/nutrition_code/paths.do"

// Start with my data, save the mean of HEI (USDA labels, in SD) by fips/year
use "$gdir/final_reg_data.dta", clear

tempfile hi_means
collapse (mean) z_hei_usda [pw = projection_factor], by(fips year)
save `hi_means'

// Load fracking dataset + merge HEI
use "$rdir/fracking/BLS_IRS_fossil_working.dta", clear
tostring fips, replace format(%05.0f)

merge m:1 fips year using `hi_means', nogenerate keep(master match)
global cluster_county "fips year"


keep if id_industry ==1
encode fips, gen(fips_code)
xtset fips_code year 


// ============================================================================
// TABLE FOR THE DECK: tabs/fracking/fracking_hei.tex
// The regression of their Table 1 (new production per capita this year and last
// year, county and year fixed effects, clustered on county and year), with the
// county's mean HEI from Nielsen on the left side.
// Column 1 is their own wage outcome, columns 2 and 3 are the HEI.
// Panel A is their OLS, Panel B is their IV.
// ============================================================================

// their wage outcome in $10,000 (one-year change in wages over last year's employment)
gen d_wages_10k = d_wages_capita / 10000

// one-year change in the county's mean HEI, the same form as their outcomes
gen d_hei = D.z_hei_usda

eststo clear

// Panel A: OLS
eststo ols1: xtivreg2 d_wages_10k L(0/1).newvalue_capita yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)
eststo ols2: xtivreg2 d_hei       L(0/1).newvalue_capita yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)
eststo ols3: xtivreg2 z_hei_usda  L(0/1).newvalue_capita yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)

// Panel B: IV, new production instrumented with their instrument
eststo iv1: xtivreg2 d_wages_10k (L(0/1).newvalue_capita = L(0/1).newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)
eststo iv2: xtivreg2 d_hei       (L(0/1).newvalue_capita = L(0/1).newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)
eststo iv3: xtivreg2 z_hei_usda  (L(0/1).newvalue_capita = L(0/1).newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)

cap mkdir "$tdir/fracking"

esttab ols1 ols2 ols3 using "$tdir/fracking/fracking_hei.tex", replace fragment booktabs ///
	b(3) se(3) star(* 0.10 ** 0.05 *** 0.01) ///
	keep(newvalue_capita L.newvalue_capita) ///
	varlabels(newvalue_capita "New production per capita, this year" L.newvalue_capita "New production per capita, last year") ///
	mtitles("Wages, change" "HEI, change" "HEI, level") collabels(none) nonotes noobs ///
	prehead("{" "\def\sym#1{\ifmmode^{#1}\else\(^{#1}\)\fi}" "\begin{tabular}{l*{3}{c}}" "\toprule") ///
	posthead("\midrule" "\textit{A. OLS} \tabularnewline")

esttab iv1 iv2 iv3 using "$tdir/fracking/fracking_hei.tex", append fragment booktabs ///
	b(3) se(3) star(* 0.10 ** 0.05 *** 0.01) ///
	keep(newvalue_capita L.newvalue_capita) ///
	varlabels(newvalue_capita "New production per capita, this year" L.newvalue_capita "New production per capita, last year") ///
	nomtitles nonumbers collabels(none) nonotes ///
	stats(N N_g, fmt(%9.0fc %9.0fc) labels("County-years" "Counties")) ///
	prehead("\midrule") posthead("\textit{B. IV} \tabularnewline") ///
	prefoot("\midrule") postfoot("\bottomrule" "\end{tabular}" "}")





// Let's try running their main regression of how fracking affects hh income
// This is their Table 1 IV Panel regression 
// I can recreate it exactly 
// Outcome = one year change in annual income divided by the one year lag of total employment.
xtivreg2 d_irsagi_capita (L(0/1).newvalue_capita = L(0/1).newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)


// REDUCED FORM 
// Let's just replace their regression outcome w/ our outcome 
// beta = .002, p = .074 -- good!! same coef. as 2SLS at HH-level 
// This is great but not quite the regression we want...This says fracking reserves increases HI
xtivreg2 hi_capita (L(0/1).newvalue_capita = L(0/1).newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)

// Remove the lags
// beta = .002, p = .039 -- great!!
xtivreg2 hi_capita (newvalue_capita = newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*)


// 2SLS
// instrument income w/ fracking IV on RHS
// Our regression was "Income increases by $10000, how much does HI increase?"
// So rescale to 10,000s of dollars
cap drop d_irsagi_capita_k d_wages_capita_k d_irswages_capita_k

g d_wages_capita_k = d_wages_capita / 10000
g d_irswages_capita_k = d_irswages_capita / 10000
g d_irsagi_capita_k = d_irsagi_capita / 10000 
g d_irsotherinc_capita_k = d_irsotherinc_capita / 10000

// Other variables are scaled by lagged employment? 
gg hi_emp = hi / L.employment

g hi_capita = hi / pop0


***************** CONTEMPORANEOUS WAGE AND INCOME OUTCOMES 
// beta = .028, p = .041
ivreghdfe hi_capita (d_wages_capita_k = newvalue_capita_ins) if sample == 1, ///
	absorb(yeardum* fips) cluster($cluster_county) 

// first differences
ivreghdfe D.hi_capita (D.d_wages_capita_k = D.newvalue_capita_ins) if sample ==1, ///
	cluster($cluster_county) absorb(yeardum*)


cap drop f_hi
g f_hi = F.hi_capita - hi_capita
	
// fwd differences
ivreghdfe f_hi (D.d_wages_capita_k = D.newvalue_capita_ins) if sample ==1, ///
	cluster($cluster_county) absorb(yeardum*)

	

***************** OTHER CONTEMPORANEOUS WAGE AND INCOME OUTCOMES 

// beta = .063, p = 0.048
ivreghdfe hi_emp (d_irswages_capita_k = newvalue_capita_ins), absorb(yeardum* fips) cluster($cluster_county) 

// beta = .014, p = .103
ivreghdfe hi_emp (d_irsagi_capita_k = newvalue_capita_ins), absorb(yeardum* fips) cluster($cluster_county) 

// beta = .0179, p = .131
ivreghdfe hi_emp (d_irsotherinc_capita_k = newvalue_capita_ins), absorb(yeardum* fips) cluster($cluster_county) 




***************** FIRST DIFFERENCES 
// beta = .028, p = .041
// a 1000$ increase in per capita wages 



***************** LEADS of outcome 
* One period lead (HI tomorrow predicted by income today?)

// beta = .03, p = .041, half as small one year out 
xtivreg2 F.hi (d_wages_capita_k = newvalue_capita_ins) yeardum* ///
    if id==1 & sample, cluster($cluster_county) fe partial(yeardum*) 

// beta = .016, p = .257, smaller and insig 2 years out 
xtivreg2 F2.hi (d_wages_capita_k = newvalue_capita_ins) yeardum* ///
    if id==1 & sample, cluster($cluster_county) fe partial(yeardum*) 


// Check first stage -- is IV stronger for wages than AGI? 
// F = 7, p-value > F is .02
xtivreg2 hi (d_wages_capita_k = newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*) first

// F = 18, p-value > F is .004
xtivreg2 hi (d_irsagi_capita_k = newvalue_capita_ins) yeardum* if id==1 & sample, cluster($cluster_county) fe partial(yeardum*) first


	
***************** CHECK PRETRENDS 
* Reduced form: does the instrument predict lagged HI?
// beta = 3.39 p = .180
xtivreg2 L.hi newvalue_capita_ins yeardum* ///
    if id==1 & sample, partial(yeardum*) cluster($cluster_county) fe
    
// beta = 2.11 p = .106	
xtivreg2 L2.hi newvalue_capita_ins yeardum* ///
    if id==1 & sample, partial(yeardum*) cluster($cluster_county) fe

// IV doesn't predict lagged HI!



// Let's rewrite as the equivalent ivreghdfe expression 
// They get beta = 176,600, SE = 22,828
// I get beta    = 176,600, SE = 24,662
// I call this a success even though reghdfe probably estimates errors slightly differently. 
ivreghdfe d_irsagi_capita ///
    (newvalue_capita L.newvalue_capita = newvalue_capita_ins L.newvalue_capita_ins) ///
    if id==1 & sample, ///
    absorb(fips yeardum*) ///
    cluster($cluster_county)
	
// So what is their first stage here? 
// beta = 1.30424, t = 2.63 
// Not super strong 
ivreghdfe newvalue_capita newvalue_capita_ins ///
    if id==1 & sample, ///
    absorb(fips yeardum*) ///
    cluster($cluster_county)

// let's add in those lagged variables they have 
ivreghdfe newvalue_capita newvalue_capita_ins (L.newvalue_capita = L.newvalue_capita_ins) ///
    if id==1 & sample, ///
    absorb(fips yeardum*) ///
    cluster($cluster_county)







	