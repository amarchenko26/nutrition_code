// ============================================================================
// build_final_reg_data.do -- the MASTER CLEANING FILE (until 2026-11-30:
// analyze/hi/syndigo/build_hi.do). It builds final/final_reg_data.dta, one row
// per household and year. Every later script starts from that file and uses
// the samples, the outcomes and the changes defined here; none defines its own.
// In order:
//   1. load the household panel and merge the panelist variables, the income
//      instrument, spending, trips and the preparation score
//   2. merge the nutrition outcomes
//   3. rename, income in $10,000
//   4. samples: non-movers, employed at t-1 (clean), heads under 60, main_sample
//   5. changes from t to t+1 of every outcome
//   6. save
// No outcome is winsorized (see the outcome lists below).
// The deck tables and figures that used to follow the save are in
// analyze/hi/build_deck_exhibits.do.
// ============================================================================

do "/Users/anyamarchenko/Documents/GitHub/nutrition_code/paths.do"
clear all
set more off

// Panelist cols: 
//   Columns: ['hhid', 'panel_year', 'projection_factor', 'projection_factor_magnet', 'household_income', 'hh_size', 'type_of_residence', 'hh_comp', 'kids', 'male_head_age', 'female_head_age', 'male_head_employment', 'female_head_employment', 'male_head_education', 'female_head_education', 'male_head_occupation', 'female_head_occupation', 'male_head_birth', 'female_head_birth', 'marital_status', 'race', 'hisp', 'panelist_zip_code', 'fips_state_code', 'fips_county_code', 'region_code', 'wic_indicator_current', 'wic_indicator_ever_not_current', 'household_income_label', 'household_income_midpoint', 'hh_comp_label', 'kids_label', 'male_head_age_label', 'female_head_age_label', 'male_head_employment_label', 'female_head_employment_label', 'male_head_education_label', 'female_head_education_label', 'marital_status_label', 'race_label', 'hisp_label']

//hh_employed: 0/1 indicator, averaged across heads (so a two-earner household = 1.0, one-earner = 0.5, no earner = 0.0)
// hh_avg_workhours_if_employed 
* Under 30 hours --> 20 
* 30-34 hours --> 32
* 35+ hrs --> 40
* Not Employed --> 0 (excluded from hh_avg_workhours_if_employed, included in hh_avg_workhours)

// expenditure cols
// ['hhid', 'spend_total', 'spend_produce', 'spend_bread', 'spend_whole_bread', 'spend_high_sugar', 'spend_magnet_data', 'spend_dairy_milk_refrigerated', 'spend_reference_card_meat', 'spend_soft_drinks___carbonated', 'spend_cereal___ready_to_eat', 'spend_soft_drinks___low_calorie', 'spend_bakery___bread___fresh', 'spend_cookies', 'spend_yogurt_refrigerated', 'spend_candy_chocolate', 'spend_reference_card_fruits', 'spend_soup_canned', 'spend_reference_card_prepared_foods', 'spend_ice_cream___bulk', 'spend_fresh_fruit_remaining', 'spend_snacks___potato_chips', 'spend_pizza_frozen', 'spend_cheese___shredded', 'spend_reference_card_poultry', 'spend_eggs_fresh', 'panel_year', 'spend_share_produce', 'spend_share_whole_bread', 'spend_share_high_sugar']


// hh_avg_yrsofschool: education in years of schooling (6/10/12/14/16/18), averaged across both heads; single head used if only one present
// hh_avg_workhours: weekly hours worked (24/32/40 for employed, 0 for not employed), averaged across heads
// hh_employed: 0/1 indicator, averaged across heads (so a two-earner household = 1.0, one-earner = 0.5, no earner = 0.0)

// ============================================================================
// Load HH panel
// ============================================================================

pq use using "$idir/panel_dataset/panel_hh_year.parquet", clear

tostring zip_code, replace format(%05.0f)

egen zip_by_year = group(zip_code panel_year)

// N = 289k
merge 1:1 household_code panel_year using "$idir/panelists/panelists_all_years.dta", ///
	keepusing(hh_avg_yrsofschool hh_avg_workhours hh_avg_workhours_if_employed hh_employed ///
	          male_head_occupation female_head_occupation fips_county_code fips_state_code age_and_presence_of_children ///
	          household_composition hispanic_origin race obesity n_dietary_conditions hypertension ///
	          heart_disease diabetes_type1 diabetes_type2 cholesterol any_metabolic_disease ///
	          male_head_status female_head_status male_head_employed female_head_employed ///
	          n_heads n_head_earners hh_total_workhours ///
	          has_recovered_partner recovered_partner_sex n_recovered_partner_earners n_earners_total) ///
	keep(master match)

drop _merge


merge 1:1 household_code panel_year using "$idir/panel_dataset/iv_income.dta", ///
	keepusing(iv_income_zip iv_income_fips iv_cell_n_lo_fips iv_cell_n_lo_zip cell_zip_share) ///
	keep(master match)

drop _merge


// spending on high-sugar products, classified with USDA labels (build_expenditure_panel.py usda);
// merged first and renamed, because the Syndigo file below has a column of the same name
merge 1:1 household_code panel_year using "$idir/panel_dataset/expenditure_hh_year_usda.dta", ///
	keepusing(spend_high_sugar) keep(master match)
drop _merge
rename spend_high_sugar spend_high_sugar_usda

merge 1:1 household_code panel_year using "$idir/panel_dataset/expenditure_hh_year.dta", ///
	keepusing(spend_total spend_produce spend_high_sugar  spend_soft_drinks___carbonated spend_cookies spend_ice_cream___bulk spend_share_produce) ///
	keep(master match)
	
drop _merge 


merge 1:1 household_code panel_year using "$idir/panel_dataset/trips_hh_year.dta", ///
	keepusing(n_trips avg_spend_trip) ///
	keep(master match)
	
drop _merge

merge 1:1 household_code panel_year using "$idir/panel_dataset/panel_prep_time.dta", ///
	keepusing(prep_time_raw prep_time) keep(master match)
	
drop _merge

// (The clean sample flag is defined in the Samples section below: it needs the
// lag of the occupation, so it comes after xtset.)

// ============================================================================
// Nutrition outcomes
//
// MAIN OUTCOME: the Healthy Eating Index from USDA labels, hei_usda (0-100).
// lhei_usda is the linearized HEI of Allcott et al. from the same labels;
// hei_usda_90 leaves out the fatty-acid component and rescales.
// CHECK: the same two indices from Syndigo labels, hei_syndigo and lhei_syndigo.
// OLDER SIMPLE INDEX (Allcott et al.'s Health Index formula): hi from Syndigo
// labels (already in the household panel) and hi_usda from USDA labels, with
// the parts of the diet from USDA labels (sugar, sodium, added sugar, produce,
// whole grains).
// ============================================================================

// HEI, USDA labels (build/hi/full_hei/build_hei_panel.py)
merge 1:1 household_code panel_year using "$idir/panel_dataset/hei_usda_panel.dta", ///
	keepusing(hei_usda hei_usda_90 lhei_usda) keep(master match)
drop _merge

// HEI, Syndigo labels (build_hei_panel.py syndigo)
merge 1:1 household_code panel_year using "$idir/panel_dataset/hei_syndigo_panel.dta", ///
	keepusing(hei_syndigo lhei_syndigo) keep(master match)
drop _merge

// Simple index and parts of the diet, USDA labels (build/hi/usda/build_hi_usda_panel.py)
merge 1:1 household_code panel_year using "$idir/panel_dataset/hi_usda_panel.dta", ///
	keepusing(hi_usda hi_usda_allcott rHI_usda total_cals_usda ///
	sugar_per_1000cal_usda sodium_per_1000cal_usda addsugar_per_1000cal_usda ///
	addsugar_cal_share_usda produce_usda whole_usda) keep(master match)
drop _merge

rename *, lower

tostring fips_state_code, replace format(%02.0f)
tostring fips_county_code, replace format(%03.0f)
g fips = fips_state_code + fips_county_code

ren age_and_presence_of_children kids
ren household_code hhid
ren household_composition hh_comp
ren household_size hh_size
ren hispanic_origin hisp
ren spend_soft_drinks___carbonated spend_soda
ren spend_ice_cream___bulk spend_icecream
ren panel_year year 

// state-by-year fixed effects
egen year_state = group(year fips_state_code)

// ============================================================================
// Outcome lists, used for the changes from t to t+1 below.
//
// NO OUTCOME IS WINSORIZED (Anya 2026-11-30, following Allcott et al., who do
// not winsorize household outcomes; households that buy very little are
// already left out of the panel by their rule, purchases above 5% of calorie
// need). Until 2026-11-30 hi, hi_usda and n_trips were winsorized at the 1st
// and 99th percentiles here. Later scripts must not winsorize these either.

global outcomes_index hei_usda hei_usda_90 lhei_usda hei_syndigo lhei_syndigo ///
	hi hi_allcott hi_usda hi_usda_allcott
global outcomes_diet  total_cals sugar_per_1000cal sodium_per_1000cal produce whole rhi_per_1000cal ///
	total_cals_usda sugar_per_1000cal_usda sodium_per_1000cal_usda addsugar_per_1000cal_usda ///
	addsugar_cal_share_usda produce_usda whole_usda rhi_usda
global outcomes_shop  spend_total spend_produce spend_high_sugar spend_high_sugar_usda spend_soda spend_cookies ///
	spend_icecream spend_share_produce n_trips avg_spend_trip prep_time prep_time_raw
global outcomes $outcomes_index $outcomes_diet $outcomes_shop


// ============================================================================
// Make income 10k rather than 1k 
replace real_income = real_income / 10


// ============================================================================
// Define Movers

bysort hhid zip_code (year): gen byte uniq_zip = (_n == 1)

* Count how many distinct zip codes each household has
bysort hhid: egen n_unique_zip = total(uniq_zip)
gen byte movers = (n_unique_zip > 1)

label define movers_lbl 0 "non-mover" 1 "mover"
label values movers movers_lbl

// Define movers by change in FIPS
bysort hhid fips (year): gen byte uniq_fips = (_n == 1)

bysort hhid: egen n_unique_fips = total(uniq_fips)
gen byte movers_f = (n_unique_fips > 1)
la var movers_f "FIPS movers"

label define movers_lblf 0 "non-mover" 1 "mover"
label values movers_f movers_lblf

xtset hhid year


// ============================================================================
// Samples. Defined here and nowhere else.
//
// movers_f == 0  households that never change county (defined above)
// clean == 1     employed at t-1. The household's occupation is the male head's,
//                unless there is no male head or he is in the armed forces (7),
//                then the female head's. Employed = codes 1-6, 8, 9, 11.
//                Missing when the household is not in the panel at t-1.
// under60 == 1   the heads' average age is under 60 at t+1 (age at t plus one)
// main_sample    all three: the default sample of the income IV tables

gen occ_src = male_head_occupation
replace occ_src = female_head_occupation if missing(occ_src) | inlist(occ_src, 0, 7)
gen byte emp_cell = inlist(occ_src, 1, 2, 3, 4, 5, 6, 8, 9, 11) if !missing(occ_src) & !inlist(occ_src, 0, 7)
gen byte clean = (L.emp_cell == 1) if !missing(L.emp_cell)

gen byte under60 = (avg_age_hh_head + 1 < 60)

gen byte main_sample = (movers_f == 0 & clean == 1 & under60 == 1)

la var occ_src     "Occupation of the household (male head, else female head)"
la var emp_cell    "Employed occupation (codes 1-6, 8, 9, 11)"
la var clean       "Employed at t-1"
la var under60     "Heads' average age under 60 at t+1"
la var main_sample "Non-mover, employed at t-1, heads under 60"


// ============================================================================
// Changes from t to t+1 of every outcome. Defined here and nowhere else.
//
// f_<outcome>   = outcome at t+1 minus outcome at t, in the outcome's own units
// z_<index>     = the index in standard deviations: minus its mean, over its SD,
//                 both projection-weighted over non-mover household-years
// fz_<index>    = z at t+1 minus z at t. fz_hei_usda is the outcome of the main
//                 regression.
// f_inc, f_iv   = the same change for income and for the instrument

foreach v of global outcomes {
	gen f_`v' = F.`v' - `v'
}

foreach v of global outcomes_index {
	quietly summarize `v' [aw = projection_factor] if movers_f == 0
	gen z_`v'  = (`v' - r(mean)) / r(sd)
	gen fz_`v' = F.z_`v' - z_`v'
}

gen f_inc = F.real_income - real_income
gen f_iv  = F.iv_income_fips - iv_income_fips

// Labor supply variable construction (head hours, FT/PT/NE indicators, forward
// diffs, head-specific shocks) moved to analyze/labor_supply/1_build_labor_supply_data.do

// ============================================================================
// Save the data. The cleaning ends here.
save "$gdir/final_reg_data.dta", replace

di "build_final_reg_data.do complete"
