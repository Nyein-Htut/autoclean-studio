# Capstone defense guide

## 60-second project explanation

AutoClean Studio is a Databricks-based, context-aware semi-automated data cleaning framework. It profiles uploaded tabular data with PySpark, detects common quality issues, calculates transparent suitability and impact indices, routes risky cases to human review, executes only explicitly approved supported transformations, and stores source lineage, decisions, outputs and validation evidence in Unity Catalog and Delta Lake. Its contribution is the risk-aware human-in-the-loop workflow and auditability, not a claim that it invented standard data-quality algorithms.

## Likely viva questions

### Why is this not just another missing-value or outlier detector?
The individual detectors are established techniques. The capstone integrates them with column context, separate suitability and impact scoring, conservative routing, explicit human decisions, validation and audit records in one operational workflow.

### Why use two scores?
Suitability estimates whether a proposed transformation fits the field and observed data. Impact estimates the potential harm if the transformation is wrong. A transformation can be statistically suitable but still high impact because it affects a critical financial field.

### Are the scores probabilities?
No. They are heuristic indices on a 0–100 scale. Their factors and weights are visible, persisted and open to sensitivity analysis. They are not calibrated probabilities or guarantees.

### Why not automatically impute missing values?
Missingness alone does not identify its mechanism or establish that a replacement is valid. Imputing transaction IDs, amounts or dates can create false business records. The current implementation therefore routes missing values to review and supports quarantine only after explicit approval.

### Why use IQR?
IQR is a robust descriptive rule for identifying statistical extremeness without assuming a normal distribution. It does not identify fraud or prove invalidity, so outliers are flagged and never automatically deleted.

### Why use Databricks?
The project is designed for distributed Spark processing and governed persistence. Uploaded files go to Unity Catalog Volumes, PySpark jobs process them on Databricks serverless compute, and Delta tables persist profiles, issues, decisions, outputs and audit events. The React application is an interface/orchestrator, not the cleaning engine.

### What is the system's current limitation?
It supports a bounded set of detectors and conservative transformations. It does not infer business semantics reliably, determine MCAR/MAR/MNAR, or perform automatic imputation. The front end and app deployment still need to be built and tested in the student's own Databricks workspace.

### How will you evaluate it?
Use synthetic data with a ground-truth manifest plus a public dataset. Compare detection precision/recall/F1, repair correctness, harmful change rate, review workload, valid-row retention and runtime against a naive fully automated baseline. Do not report metrics until the experiment has actually been run.

## Important defense discipline

- Do not describe a score as a probability.
- Do not claim outliers are errors or fraud.
- Do not claim the framework discovers missingness mechanisms.
- Do not claim novelty for IQR, null checks or deduplication.
- Do not present synthetic fixture results as real-world performance.
- Distinguish implemented features from proposed extensions.
