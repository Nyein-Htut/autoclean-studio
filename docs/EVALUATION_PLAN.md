# Experimental evaluation plan

## Research questions

1. How accurately does AutoClean detect planted data-quality issues across financial and general tabular datasets?
2. Does risk-aware routing reduce harmful transformations compared with a naive fully automated baseline?
3. How do suitability/impact weights and thresholds change review workload and transformation outcomes?

## Datasets

- A reproducible synthetic financial transaction dataset with planted missingness, whitespace variants, exact duplicates and statistical outliers, with a ground-truth manifest.
- One public tabular dataset with a clearly documented license and schema; select a financial simulation dataset such as PaySim only after verifying source terms and column definitions.

## Baseline

A deliberately simple fully automated baseline: trim all strings, remove exact duplicates, median-impute numeric nulls and mode-impute categorical nulls. Run it only in an isolated evaluation notebook and compare against known original values. Do not use this baseline as AutoClean's default behavior.

## Metrics

- Issue detection precision, recall and F1 per issue type.
- Repair correctness against planted ground truth.
- Harmful change rate: number of altered records/fields judged incorrect divided by all altered records/fields.
- Human-review workload: recommendations routed to review divided by all recommendations.
- Imputation MAE/RMSE only on deliberately masked values where original values are known.
- Valid-row retention and quarantine rate.
- Processing time and dataset size.

## Experimental protocol

1. Freeze dataset versions and ground-truth labels.
2. Run AutoClean and baseline on identical input snapshots.
3. Record all run IDs, code versions, configuration and output tables.
4. Calculate metrics from the ground-truth manifest, not from UI summary counts.
5. Repeat across multiple random seeds for synthetic masking.
6. Perform sensitivity analysis by varying the score weights and routing thresholds.
7. If classmates review cases, record their decisions independently; otherwise label approval simulations explicitly as simulated.

Do not invent results. The project repository contains no fabricated precision, recall, F1 or improvement claims.
