# Methodology and algorithm specification

## Research contribution

AutoClean does not claim to invent missing-value detection, IQR outlier detection, or duplicate detection. Its contribution is a coherent context-aware workflow that combines transparent data profiling, rule-based recommendations, separate suitability and impact indices, human approval, conservative execution, validation, and auditability.

## Pipeline

1. Preserve the uploaded CSV as an immutable file in a Unity Catalog Volume.
2. Read it with Spark and infer the initial schema.
3. Profile each column: inferred type, non-null count, missing count/share, approximate distinct count and sample values.
4. Detect exact full-row duplicates, missing/blank cells, string whitespace variants and numeric IQR outliers.
5. Calculate recommendation suitability and transformation impact indices.
6. Present evidence to the user; store explicit decisions in Delta.
7. Execute only supported approved actions.
8. Persist cleaned and quarantined rows, validation report and audit events.

## Suitability index

\[C = 0.20T + 0.25R + 0.35S + 0.20B\]

- `T`: type compatibility
- `R`: column-role compatibility
- `S`: statistical suitability
- `B`: business-rule compatibility

Each factor is a 0–100 engineering judgement encoded as an explicit rule. The system persists each factor in `score_evidence`. The result is a heuristic suitability index, **not** the probability that a transformation is correct.

## Impact index

\[I = 0.40F + 0.35D + 0.25E\]

- `F`: field criticality
- `D`: affected share, expressed as a percentage from 0 to 100
- `E`: irreversibility / potential harm of a mistaken action

The factor values and formula are persisted for inspection. Weights and thresholds are initial design choices, not empirically optimized parameters; the evaluation plan includes sensitivity analysis.

## Implemented detection rules

- **Missing values:** null or blank values; missingness mechanism is not inferred.
- **Exact duplicates:** rows identical across all original columns.
- **Whitespace variants:** strings with leading/trailing whitespace.
- **IQR outliers:** numeric values outside Q1 − 1.5×IQR or Q3 + 1.5×IQR. This is statistical extremeness only.

## Implemented transformations

- Trim leading/trailing whitespace only after explicit approval.
- Remove exact full-row duplicates only after explicit approval.
- Quarantine rows with missing values only after an explicit quarantine decision for that column.
- No automatic imputation in this release.
- No outlier deletion.

## Financial-data safety policy

Never impute missing transaction IDs, amounts, or dates. Negative amounts may represent reversals or corrections and must be reviewed, not deleted. Ambiguous dates require review. Unknown categories are retained. Missing gender is never guessed. Date parseability does not prove semantic correctness.

## Limitations

The current processing notebook infers a schema from CSV and profiles a bounded set of common issue types. It does not infer domain semantics reliably, identify MCAR/MAR/MNAR, or prove business validity. Row numbers are per-run processing identifiers, not stable business keys. The app currently displays a bounded preview of results; full exports and richer rule authoring are planned extensions, not represented as completed features.
