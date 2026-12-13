# Architecture

```mermaid
flowchart TD
  U[User] --> UI[React + TypeScript]
  UI --> API[FastAPI Databricks App]
  API -->|Upload CSV| VOL[Unity Catalog Volume]
  API -->|Submit Job| JOB[Databricks Job]
  JOB --> SPARK[PySpark Serverless Notebook]
  VOL --> SPARK
  SPARK --> DELTA[Delta Lake tables]
  API -->|SQL Connector| WH[Databricks SQL Warehouse]
  WH --> DELTA
  DELTA --> UI
```

## Data zones

- Immutable source: original CSV in a Unity Catalog Volume.
- Operational metadata: `runs`, `column_profiles`, `issues`, `decisions`, `audit_events`.
- Output: `cleaned_rows`, `quarantine_rows`, `validation_reports`.

## Trust boundaries

- The browser never receives Databricks credentials.
- The Databricks App uses its managed service-principal identity.
- The app uses SQL Warehouse for table queries and Jobs API for Spark execution.
- The job identity and app identity need only the privileges required for their tasks.
- No local database or local dataframe engine is used as a production fallback.
