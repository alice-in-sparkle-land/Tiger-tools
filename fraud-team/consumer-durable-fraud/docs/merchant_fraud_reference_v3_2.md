# Merchant Fraud Workbench — decision and output reference

**Version:** V3.0.2-yarn | **Reference date:** 14 December 2026

Source: actual `merchant_fraud_workbench_v3_0_2.ipynb` code and our decision discussions D001–D200. This is a thematic consolidation, not a verbatim transcript of all 200 entries. Examples are synthetic unless explicitly marked observed. Notebook runtime and performance are not yet verified. No notebook changes are made here.

## 1. Start here: what does a trigger mean?

A loan flag describes behavior; a merchant trigger determines eligibility for investigation; a score ranks statistical abnormality; a priority ranks eligible merchants. None establishes confirmed fraud. Original disbursed principal is exposure, not outstanding balance, realized loss or guaranteed savings.

| Layer | Example | Meaning |
|---|---|---|
| Loan | `direct=1` | Recent cash application AND high-risk product on the same loan |
| Customer within merchant | `k=12` | 12 distinct customers with at least one direct loan |
| Merchant | `exposure_trigger=true` | Direct principal in recent 30 days reaches VND 200M |
| Merchant | `statistical_trigger=true` | Weighted robust score reaches configured threshold |
| Action | `INVESTIGATE` | At least one investigation trigger fired |
| Priority | `priority=3` | Third in eligible queue, not probability of fraud |

### Exact trigger logic in V3.0.2

| Column | Default condition | Role / reason |
|---|---|---|
| `exposure_trigger` | `direct_principal >= 200000000` | Independent 30-day financial escalation, even for small shops |
| `rapid_exposure` | `direct_7d >= 200000000` | Urgency ranking; not separately OR-ed into action (with nonnegative amounts and same threshold it implies exposure trigger) |
| `breadth_trigger` | `k >= 40` | Absolute suspicious customer breadth; provisional threshold |
| `rate_trigger` | `n >= 10` AND (`raw_rate >= .30` OR `peer_excess >= .15`) | High absolute concentration or excess above peer; provisional thresholds |
| `statistical_trigger` | `robust_score >= statistical_threshold` (default 80) | Combined abnormality; NULL score becomes false |
| `quality_review` | `unknown_change >= .20` AND `unknown_rate >= .20` | Separate missing-data review, not investigation trigger |

`INVESTIGATE = exposure_trigger OR breadth_trigger OR rate_trigger OR statistical_trigger`. Otherwise `WATCH` if k>0 and raw_rate or watch_adjusted_rate >= .20; otherwise `MONITOR`. A quality review may coexist with any action. `MONITOR` is not a clearance. No automatic blocking, no persistent case state, no emergency action in this version.

### Worked trigger examples

| Shop | n | k | 30d direct | 7d direct | Peer excess | Score | Trigger / action |
|---|---:|---:|---:|---:|---:|---:|---|
| A | 8 | 8 | 200M | 200M | NULL | NULL | Exposure + rapid; INVESTIGATE despite small n |
| B | 100 | 10 | 150M | 50M | 0.02 | 85 | Statistical only; INVESTIGATE |
| C | 100 | 40 | 100M | 20M | 0.10 | 60 | Breadth + rate; INVESTIGATE |
| D | 20 | 5 | 100M | 50M | 0.08 | 50 | WATCH (raw rate 25%) |
| E | 100 | 2 | 20M | 0 | 0.01 | 10 | MONITOR |

Values illustrative; scores and peer excess supplied rather than derived. A 200M associated-only amount does not trigger exposure. Triggers can overlap; never sum their counts as unique merchants.

## 2. Decision register — consolidated by theme

Status: **Agreed** = user business choice; **Proposed** = candidate not finalized; **Implemented** = present in code, not runtime validated; **Pending** = not fully implemented. Numeric defaults other than the agreed-in-principle exposure threshold are calibration candidates.

| IDs | Decision and status | Reason and example |
|---|---|---|
| D001–005 | Agreed: conservative high-impact detection, primary smoothing, sensitive small-shop watchlist, 7/30-day 200M escalation | 4/5 flagged may be coincidence; 200/500 is stronger. A small shop reaching 200M still escalates. |
| D006–020 | Agreed: unique loan IDs, legitimate NULL retained, observed exposure prioritized, missingness monitoring and Sales review. Proposed quarantine, coverage/bounds, employee monitoring | 40 positive/10 negative/50 unknown is 40% known positive, not 80% of all. A sudden coverage collapse needs review. Code fails invalid inputs rather than quarantining. |
| D021–027 | Agreed: distinguish systemic vs local change, consult Sales/System, configurable comparable peers, leave target out, fallback | Shop missingness +37pp vs portfolio +1pp is more local than +37 vs +35pp. |
| D028–038 | Agreed: explicit timeframes, rapid purchases, changing product proxy, point-in-time signals; proposed rolling lookback/buffer | Two purchases one day apart more concerning than 26 days; Nov 9/10 should not be missed at period boundary. |
| D039–052 | Agreed: attribute participating merchants, separate direct/associated, prioritize direct, current classification for historical comparison, seasonality and absolute alerts; proposed detection history/systemic incident | 25M +30M direct and 15M associated =70M linked, but only55M direct. Portfolio-wide 40% vs historical10% remains concerning. |
| D053–060 | Agreed: breadth matters, joint cash/product stronger, repeat not mandatory; proposed separate joint/enhanced metrics | 10 customers with two loans each vs one customer with20, equal exposure: prefer breadth. 80 joint customers without repeat still matter. |
| D061–075 | Confirmed cash flag is recent cash application; agreed no future applications, deduplicate portfolio customers/loans, cross-shop breadth and shared customers; proposed network clustering | One customer at three shops = one portfolio customer, three loans, all principal counted once. Shared customers suggest coordination, not proof. |
| D076–084 | Agreed: deterioration and persistent high risk both matter; proposed persistence, intervention history, unresolved age | 40% for four months can outrank recent rise from5% to25%. |
| D085–107 | Confirmed scarce delayed fraud labels, FPD1/7/30 available; agreed stronger behavior at equal FPD; proposed mature cohorts, selection bias handling, separate credit/fraud dimensions | Uninvestigated is not cleared; FPD is not fraud. Do not wait for default before behavioral alert. |
| D108–120 | Agreed customer-weighted reliable comparable peer, diversity; proposed reference size, dominance and effective count | One 9,600-customer shop dominates four 100-customer shops; weighted benchmark reflects volume, merchant median reflects typical shop. Prefer 20 reference shops over one. |
| D121–127 | Agreed no penalty for missing new-shop history, 30d cumulative 200M; proposed independent channels and calibration | Two weeks of 100M each can trigger 30d exposure even if neither week reaches200M. |
| D128–145 | Agreed one active case, update exposure, 3–4 day follow-up subject to deadline, emergency escalation and human-approved blocking; reopened merchants evaluated equally | 200M case jumps to1.5B before deadline: notify immediately and seek containment approval. Pending persistent case management. |
| D146–158 | Agreed volume growth and absolute breadth matter; financial exposure primary when evidence comparable; proposed tradeoff calibration | 2B vs1B at comparable evidence: prioritize2B; same exposure with more customers: prefer breadth. |
| D159–170 | Agreed breadth can outweigh modest exposure difference (interpreted answer), extreme small-shop growth meaningful but uncertain, low confidence cannot suppress exposure | 1.2B/20 customers vs1B/100 may favor latter; 3→10 loans is uncertain, not automatically normal. |
| D171–180 | Agreed dynamic priority and maximum waiting deadline; proposed separate assignment/investigation deadlines, original eligibility date | New high-risk shop can jump queue but older eligible shops need review by deadline. Stateless V3 does not enforce this. |
| D181–186 | Required reporting date and historical execution; proposed versioning, cadence, partitioning, separate outcome evaluation | Dec10 snapshot must use only information before Dec10. Implemented dated backtest, weekly default. |
| D187–192 | Agreed cap scores, NULL if MAD/IQR zero, complementary evidence coverage, stronger behavioral weight; proposed 70:30 split | A single extreme component cannot dominate; 80 score with four complementary components preferred over two at equal exposure. |
| D193–200 | Agreed selectivity, maximize confirmed exposure at equal capacity subject to precision, false-positive costs include relationships/revenue/blocking, capacity not target, seasonal threshold adjustment, unseen-period testing | Prefer 35 strong cases over filling50 slots with weak evidence; at equal capacity choose50B vs15B if precision acceptable. Seasonal threshold can rise without disabling independent exposure. |

### Open decisions / implementation gaps

- Exact precision floor, investigation capacity, cost of false positives, score weights, peer thresholds, product/cash lookback definitions, exposure bands and seasonal thresholds require calibration.
- D181–200 do not mean every proposal was approved. D199 independent exposure under seasonality is implemented and consistent with earlier absolute escalation decisions.
- Persistent eligibility when loans age out was discussed but not explicitly resolved; do not infer approval. Case deadlines, emergency notifications, network clusters, intervention history and portfolio-level alert rules remain pending.
- Current peer mapping must be stable within merchant across input; historical mapping/version handling requires upstream point-in-time data. No actual resale prices are assumed.

## 3. Output dictionary — actual V3.0.2 schema

`run_engine(df,end)` returns a dictionary. `merchant` contains all merchants with recent loans; `investigation` only eligible rows plus priority; `top` first TOP_K (10 default); `watch` WATCH rows; `quality` quality_review rows; `portfolio` one aggregate row; `loans` recent loan evidence; `cache` cleanup object. `priority` is not in the live `merchant` table; historical writer left-joins it. Rates are fractions (0.30 =30%), changes are fraction differences (0.15 =15 percentage points). Monetary columns use source currency, assumed VND.

### Merchant identity, counts and behavior

| Column | Definition |
|---|---|
| `shop`, `peer_0`, `peer_1`, ... | Merchant ID and optional configured peer levels; default none |
| `as_of`, `as_of_date` | Same exclusive reporting cutoff; use as_of_date as canonical key with shop |
| `n`, `k` | Distinct recent shop-customer pairs; number with >=1 direct loan |
| `raw_rate` | k/n, includes unknown customers in denominator |
| `enhanced_rate` | Share of customers with at least one loan linked to repeat/joint episode |
| `cash_observed_rate`, `liquid_observed_rate` | Mean of customer-level maximum known cash/product flag, excludes NULL maxima |
| `unknown_rate` | Share of customers with any unknown cash flag, even if another loan has known flag |
| `cross_shop_rate` | Share with at least one loan day having >=2 distinct shops in rolling maximum lookback |
| `repeat_rate_1`, `repeat_rate_7`, `repeat_rate_30` | Share with >=2 loans in corresponding rolling elapsed-day window across all shops |
| `possible_extra`, `upper_rate` | Customers without direct flag but with unknown joint flag; (k+possible_extra)/n upper bound |
| `recent_loans`, `principal` | Recent unique loan count and original principal |
| `direct_principal`, `direct_7d` | Principal of direct loans in recent 30/7 days |
| `associated_principal` | Linked non-direct principal, separate from direct |
| `unknown_principal` | Principal with unknown joint status; may overlap associated principal, do not add blindly |

### Benchmark and volume

| Column | Definition |
|---|---|
| `baseline_n`, `baseline_rate`, `baseline_unknown` | Previous 30-day merchant count, raw rate and unknown rate; NULL if no history |
| `ref_n`, `ref_k`, `ref_shops` | Historical peer customer-pair count, direct count and merchant count excluding target |
| `peer_rate`, `peer_unknown` | Customer-weighted historical reference rates |
| `peer_max_share`, `effective_shops` | Largest peer share and inverse concentration (ref_n² / sum of squared merchant counts) |
| `reference` | Selected configured peer column name or portfolio fallback |
| `adjusted_rate`, `watch_adjusted_rate` | (k + prior × peer_rate)/(n + prior), prior30/5 respectively; NULL without peer |
| `peer_excess` | adjusted_rate minus peer_rate |
| `historical_change`, `unknown_change` | Recent raw/unknown rate minus own baseline |
| `historical_loans` | Count in prior60 days, zero if none |
| `volume_ratio` | (recent_loans/30)/(historical_loans/60); NULL if zero history |
| `volume_reliable` | volume_ratio only if historical_loans >=30 |
| `daily_volume_change` | Recent daily loan count minus historical daily count |

Peer defaults: >=500 reference customer pairs, >=5 shops, max shop share <=50%; first reliable configured level wins, then portfolio. Default PEER_LEVELS=[] means portfolio only. Example 4/5 with peer10% and prior30 gives20%; 400/500 gives76.04%.

### Robust scoring and routing

For each field `raw_rate`, `enhanced_rate`, `historical_change`, `volume_reliable`, `peer_excess`, `repeat_rate_1`, the notebook adds `<field>_cnt`, `<field>_median`, `<field>_scale`, `<field>_score`. These mean number of eligible non-null merchants, approximate median, robust scale and capped component score. Reference is current portfolio of merchants with n>=10 (not segmented peer MAD and not leave-one-out). Minimum20 valid shops. Scale =1.4826×MAD, else IQR/1.349; if both zero component NULL. Score =20×clip((value−median)/scale,0,5). No p-values or formal significance tests. Uncapped Z is not stored.

| Column | Meaning |
|---|---|
| `robust_score` | Weighted average of available components: raw40%, enhanced30%, historical20%, volume10%; peer_excess and repeat_rate_1 scores diagnostic only |
| `score_components` | Number of available weighted components (0–4) |
| `evidence_coverage` | Sum of available weights / total weights, not probability or independent evidence count |
| `statistical_threshold` | Default80 or configured seasonal threshold |
| `exposure_trigger`, `rapid_exposure`, `breadth_trigger`, `rate_trigger`, `statistical_trigger`, `quality_review`, `action` | See exact conditions in section1 |
| `exposure_band` | floor(direct_principal / 250M) |
| `priority` | Rank among INVESTIGATE only; order: rapid first, exposure band descending, k descending, robust score descending NULL last, direct principal descending, evidence coverage descending, shop ascending |

Example median10%, MAD1pp, observed14% gives Z2.70 and score54.0. If raw score80 and enhanced80 are available but historical and volume missing, robust score80, coverage70%, components2. Coverage is only a late tie-breaker in current code, not a separate trigger. Raw score uses unsmoothed raw_rate; smoothing affects peer_excess and watch logic. Correlated raw/enhanced signals may double-count evidence; calibrate.

### Loan evidence table

| Columns | Meaning |
|---|---|
| `shop`, `customer`, `loan`, `date`, `product`, `amount` | Standardized source IDs, disbursement date, product and principal |
| `cash_raw`, `cash`, `liquid`, optional `liquid_raw`, `peer_i` | Source and normalized flags; liquid is product-risk proxy, not measured resale liquidity |
| `joint` | cash=1 AND liquid=1; Spark three-valued logic allows NULL |
| `day` | Calendar days since 1970-01-01 |
| `loans_1/7/30`, `joint_1/7/30` | Rolling loan count and maximum joint flag at customer-day, inclusive range [-d,0] |
| `first_link_day` | Earliest qualifying trigger day within d days on/after loan day, within snapshot cutoff; integer epoch-day |
| `shops_rolling` | Exact distinct shops in max rolling window |
| `direct` | joint with NULL mapped to0 for known-positive counting only |
| `enhanced` | first_link_day exists; episode requires >=2 loans and >=1 joint in max lookback |
| `associated_only` | enhanced=1 and direct=0 |
| `as_of_date` | Snapshot cutoff |

Same-day activity is grouped at day level, not real-time order. A later repeat may link an earlier loan only in a later snapshot; never use future cash applications to rewrite historical cash flags. Current linking uses a bounded future trigger within snapshot; validate episode attribution edge cases.

### Portfolio and persisted metadata

`customers`, `direct_customers` count unique people across shops; `loans`, `principal`, `direct_principal`, `associated_principal` aggregate unique loans; `as_of_date` identifies snapshot. Portfolio metrics do not currently generate a systemic alert. Backtest writes `model_version`, `config_version`, `source_version` to merchant/portfolio/optional loan Parquet tables. Live outputs do not automatically include these version fields.

## 4. Original synthetic example

| Shop | n | k | raw_rate | principal | direct_principal | associated_principal |
|---|---:|---:|---:|---:|---:|---:|
| S01 |3|2|66.67%|95M|80M|0|
| S02 |2|0|0%|45M|0|0|
| S03 |1|1|100%|30M|30M|0|

Seven loans, six unique customers,170M principal,110M direct. S01 and S03 WATCH, S02 MONITOR under defaults; no investigation trigger because small n, low exposure and no robust reference. V2 required repeat and counted only50M flagged principal. These are manually derived expectations, not Spark test results.

## 5. How to read your actual result

1. Check `as_of_date`, n, k, raw_rate and principal. Confirm the source window and denominator.
2. Read direct_principal and direct_7d, then associated/unknown principal separately.
3. Inspect all trigger columns; the action is OR logic, not a count of flags.
4. Read peer reference, adjusted rate, historical change and volume reliability. NULL is unavailable, not zero risk.
5. Read robust_score, component scores and evidence_coverage; then priority if eligible.
6. Check quality_review separately. Investigate evidence before any intervention.

```python
result['merchant'].select('as_of_date','shop','n','k','raw_rate',
    'direct_principal','direct_7d','associated_principal',
    'exposure_trigger','rapid_exposure','breadth_trigger','rate_trigger',
    'statistical_trigger','robust_score','evidence_coverage',
    'quality_review','action').show(50, truncate=False)
```

The notebook's default top display omits trigger columns; the snippet above exposes them. To inspect one shop, filter before show. Close result['cache'] only after all downstream actions.

## 6. Backtesting and latest observed evidence

User-reported three-month selected population: 900 loans,53 suspicious loans,1 suspicious FPD30 event, non-suspicious FPD30 approximately0.5%. Assuming all53 mature, suspicious rate5.89% within selected900, FPD30 1.89%, lift3.77×, difference1.39pp. User also reported overall selection around0.1%; exact portfolio denominator and whether this refers to900 or53 require confirmation. One event is too sparse to establish significance; under fixed0.5% null probability, P(at least one in53)≈23.3%. Non-suspicious mature denominator and exact event count not supplied. Do not treat these as confirmed fraud or assume the existing internal trigger exactly matches V3's exposure rule.

Retain existing exposure trigger as baseline. Compare simple flag count, exposure-only ranking and V3 on identical dates and capacity, especially statistical-only merchants. Four groups: both triggers, exposure-only, statistical-only, neither. Also evaluate rate/breadth-only additions separately. Measure incremental mature FPD events and principal, confirmed fraud precision and exposure, investigation workload; avoid counting overlapping loans or repeated merchants as unique across dates. Capacity is a ceiling, not a quota. More coverage at acceptable precision is the goal, not necessarily higher lift.

### Backtest operation

90-day source requirement =30 recent + max(60 volume history,30 baseline+30 buffer). Exclusive cutoff. For Dec10: Sep11–Oct10 buffer, Oct11–Nov9 baseline, Nov10–Dec9 recent. 90 days yields one complete snapshot;180 days yields91 daily or13 weekly snapshots before outcome maturity. YARN 8 cores/128GB,50k merchants,5M rows/90 days: 64 shuffle partitions and AQE are starting settings, not measured optimal. Sequential weekly backtest, Parquet per date, completion marker, optional loan storage (enable for FPD evaluation). No confidential data leaves internal environment.

### Evaluation function outputs

`evaluate_merchants`: keys as_of_date/shop, label status CONFIRMED or CLEARED and decision_available_date before cutoff; selected top K from priority. Outputs `selected`, `confirmed`, `cleared`, `resolved`, `unresolved`, `precision_resolved` (confirmed/resolved), `resolution_coverage` (resolved/selected), `precision_lower` (confirmed/selected), `precision_upper` ((confirmed+unresolved)/selected), `captured_known_principal`, `all_known_principal`, `missing_confirmed_amount`, `known_exposure_capture` (captured/all known, NULL if missing confirmed amount). Known exposure capture is not true recall when labels incomplete. Selection bias remains.

`evaluate_fpd`: keys as_of_date/loan, binary fpd1/7/30 and corresponding available_date before cutoff. Outputs as_of_date, horizon, n0/n1 (eligible unflagged/flagged), bad0/bad1 (events), flagged_rate, unflagged_rate, lift. **This function compares loan direct flags, not merchant exposure/statistical triggers.** For challenger evaluation join merchant trigger membership to loans and define comparable cohorts; current function does not implement that comparison or FPD principal volume. Unknown joint flags map to direct0, so consider a separate unknown cohort. FPD availability must reflect actual maturity and business definitions. `split_periods` adds evaluation_split CALIBRATION/VALIDATION/TEST using chronological cutoffs; does not itself enforce outcome maturity or prevent overlapping cohorts.

## 7. Next steps and verification

- Run synthetic Spark tests, reconcile original vs optimized results with identical windows, then sample by customer at1%,10%, full5M. Sample peer rates are not production estimates.
- Validate point-in-time cash, product, peer and outcome fields; use approved historical source versions. Live prepare validates before date filtering; backtest filters first.
- Add trigger-specific evaluation and FPD principal metrics; calibrate weights and thresholds with fixed capacity and acceptable precision, then test frozen configuration on unseen periods.
- Review output dictionary against actual Spark schema and execution. No Spark runtime test performed for this document. No production threshold or runtime guarantee.


## V3.1 reporting decisions (D201–D210)

Preserve core logic; add stage summaries, executive dashboard, trigger overlap, score bands and threshold sensitivity, merchant profile, distinct financial measures, management summary, bounded Spark reporting and this reference update. Rationale: make outputs understandable without changing detection. Example: Other only means an investigation trigger fired without exposure trigger. FPD30 report requires mature outcomes; loss scenario requires explicit assumptions. Implementation: HTML tables and bars, manual merchant selection by ID, existing stage timing; detailed stage diagnostics, interactive selector and standalone HTML export remain follow-ups. Syntax validated only; Spark runtime not tested.


## V3.2 — Private performance evaluation (Section 9)

**D211 — User decision:** run the evaluation within the organization's own Spark notebook. No real loan records, IDs, screenshots or aggregates need to be sent to ChatGPT. This decision does not authorize sharing even anonymized metrics. V3.1 detection, core model version, thresholds, priority and existing D001–D210 register remain unchanged.

**Implementation choices (evaluation only; not new production policy):** compare V3.1 exposure baseline, statistical trigger alone, and current all-trigger queue, with a ceiling on each and exact matched workload where possible. Score-only ranking prioritizes score, then V3.1 tie-breakers; exposure and all-trigger queues use V3.1 ranking. Expand only after validating actual review capacity. Provisional score threshold sensitivity values 60/70/80/90 are diagnostic, not approved policy. Default capacity 50 is illustrative, and actual evaluation cutoff must be supplied.

### Running the private evaluation

Run Sections 0–8, keep engine cache open and run Section 9. The optional five-merchant artificial fixture tests the reporting layer (not the detector); it includes late outcome records and an unknown joint flag. In the final cell set REPORT_DATE, EVALUATION_CUTOFF (actual **exclusive** date), REVIEW_CAPACITY, mapped PRIVATE_OUTCOMES and optionally PRIVATE_LABELS, then enable RUN_PRIVATE_EVALUATION. If no outcome/label DF is available, leave None. FPD30 is the default; FPD1/7/30 are supported with the appropriate availability dates. Source data stays in Spark; only bounded aggregate group rows come to the driver. No automatic file export, requests to external services or intervention is made. Existing V3.1 outputs may show merchant IDs and all output may be confidential; clear outputs before sharing code.

One report date per evaluation. Both merchant and loan tables must reconcile and, if present, model/config/source versions must be identical; repeated rolling snapshots are not disjoint cohorts. Use the same outcome definitions and qualifying dates across strategies, compare dates separately, calibrate only in earlier periods, freeze and test on later unseen dates. Detection fields remain as known at the reporting cutoff; outcomes may be observed later, but before the evaluation cutoff. A retrospective comparison of originated loans is not a measured estimate of preventable loss.

### Result dictionary (private_eval_result)

`report_date`, `evaluation_cutoff`, `capacity`, `matched`, `pair_matched`, `horizons`, `has_labels`, `rows` (bounded aggregate dictionaries) and `joint` (bounded breakdown). No raw identifiers. Main families: portfolio, eligible, capacity, matched, pair matched, capacity overlap, pair overlap, triggers. Strategy rows overlap; trigger and overlap families are each mutually exclusive. Never sum across families.

| Column | Definition |
|---|---|
| merchants, eligible_merchants | Selected/eligible shop count; eligible_merchants only for queue comparison rows |
| n, k, direct_customer_pair_rate | Sum of shop-customer pairs, direct-positive pairs, k/n; not distinct portfolio customers |
| loans, loan_coverage, loan_principal, principal_coverage | Loan count, share of snapshot loans, original principal and share of snapshot principal |
| direct_principal, direct_7d, direct_exposure_capture | 30-day direct principal (default RECENT), 7-day direct principal and selected / portfolio direct principal |
| fpd30_mature, fpd30_events, fpd30_maturity | Count of loans with a valid binary outcome available before cutoff, FPD events among them, observed-outcome share of loans |
| fpd30_rate, fpd30_lift | Events / eligible, and ratio to portfolio observed FPD rate; undefined if denominator is zero |
| fpd30_mature_principal, fpd30_event_principal, fpd30_volume_rate | Original principal of observed-outcome loans, original principal of FPD-event loans, event principal / observed principal |
| fpd30_event_capture, fpd30_event_principal_capture | Share of observed portfolio FPD events/principal in cohort; not true recall with incomplete outcomes |
| fpd30_wilson_low, fpd30_wilson_high | Descriptive 95% independent-binomial interval; correlated loans/shops violate independence, so not formal significance evidence |
| confirmed, cleared, resolved, unresolved | Merchant decision counts known before evaluation cutoff. Uninvestigated/pending/late/inconclusive remain unresolved |
| precision_resolved, resolution_coverage | Confirmed / resolved, resolved / selected; selection bias remains |
| precision_lower, precision_upper | Confirmed / total; (confirmed + unresolved) / total. Logical bounds, not statistical intervals |
| confirmed_amount, missing_confirmed_amount, known_confirmed_exposure_capture | Sum known confirmed principal; number missing confirmed amount; share of known confirmed principal, undefined if any confirmed amount missing portfolio-wide |
| joint_status, fpd30_lift_vs_observed_negative | Joint known positive, observed negative or unknown; rate ratio to observed negative within same merchant trigger group |

FPD1/7 follow the same naming pattern when selected. Money is original VND principal (report tables show millions), never assumed realized or avoidable losses. A 1-event result is not firm evidence of performance. Compare added vs displaced shops at equal review capacity; favor genuine incremental impact with adequate maturity, reliable outcomes and investigation confirmation. If little evidence or poor added yield, preserve the exposure rule and use a limited watch/pilot instead of automatically lowering thresholds. The synthetic example deliberately shows equal captured FPD events but lower captured FPD principal for V3.

**Verification:** notebook JSON and Python syntax validated; original engine cells preserved; pure ratio and Wilson functions checked. PySpark is not installed in the authoring environment, so the new Spark fixture and end-to-end YARN workload have not been executed here. Run the demo internally before production.
