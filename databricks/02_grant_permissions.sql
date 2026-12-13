-- Run as a catalog/schema owner or administrator after creating the App and Job.
-- Replace both placeholders with the service principal APPLICATION IDs (UUIDs), keeping the backticks.
-- App ID: shown in the app under Overview -> System check -> App identity.
-- Job run-as ID: Workflows -> your job -> 'Run as' -> that service principal's application ID (or your own user email if the job runs as you).
-- SIMPLER ALTERNATIVE (one statement per principal instead of nine): GRANT SELECT, MODIFY ON SCHEMA main.autoclean TO `<principal>`;
-- The App principal writes/reads metadata and uploads files; the Job run-as principal processes files and writes Delta outputs.

-- App service principal
GRANT USE CATALOG ON CATALOG main TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT USE SCHEMA ON SCHEMA main.autoclean TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.runs TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.column_profiles TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.issues TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.decisions TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.cleaned_rows TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.quarantine_rows TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.validation_reports TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.audit_events TO `<AUTOCLEAN_APP_SERVICE_PRINCIPAL>`;

-- Job run-as principal. The Job reads source CSV files and writes the Delta tables.
GRANT USE CATALOG ON CATALOG main TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT USE SCHEMA ON SCHEMA main.autoclean TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT READ VOLUME ON VOLUME main.autoclean.uploads TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.runs TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.column_profiles TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.issues TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.decisions TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.cleaned_rows TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.quarantine_rows TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.validation_reports TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
GRANT SELECT, MODIFY ON TABLE main.autoclean.audit_events TO `<AUTOCLEAN_JOB_RUN_AS_PRINCIPAL>`;
