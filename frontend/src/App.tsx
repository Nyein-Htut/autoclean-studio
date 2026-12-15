import { useEffect, useMemo, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  ArrowDownToLine,
  ArrowUpFromLine,
  BadgeCheck,
  ChevronRight,
  ClipboardList,
  Database,
  FileCheck2,
  FileSpreadsheet,
  Gauge,
  History,
  Layers3,
  LoaderCircle,
  Play,
  RefreshCw,
  ShieldCheck,
  Sparkles,
  UploadCloud,
  Workflow,
} from 'lucide-react';

type Run = {
  run_id: string;
  dataset_name: string;
  status: string;
  created_at: string;
  completed_at?: string;
  row_count?: number;
  issue_count?: number;
  error_message?: string;
};

type Issue = {
  issue_id: string;
  column_name: string;
  issue_type: string;
  severity: string;
  affected_count: number;
  affected_share: number;
  suitability_score: number;
  impact_score: number;
  recommendation: string;
  status: string;
  explanation: string;
  score_evidence: string;
};

type Profile = {
  column_name: string;
  data_type: string;
  non_null_count: number;
  null_count: number;
  null_share: number;
  distinct_count: number;
  sample_values: string;
};

const api = async (path: string, init?: RequestInit) => {
  const response = await fetch(path, {
    ...init,
    headers: {
      ...(init?.body instanceof FormData
        ? {}
        : { 'Content-Type': 'application/json' }),
      ...(init?.headers || {}),
    },
  });

  const raw = await response.text();
  let data: any = {};

  try {
    data = raw ? JSON.parse(raw) : {};
  } catch {
    data = { detail: raw };
  }

  if (!response.ok) {
    throw new Error(data.detail || `Request failed (${response.status})`);
  }

  return data;
};

const fmt = (value: any) => Number(value || 0).toLocaleString();
const short = (value: string) => value?.slice(0, 8) || '—';

const SAFE_TYPES = ['WHITESPACE_VARIANTS', 'EXACT_DUPLICATES'];

const isSafeIssue = (issue: Issue) =>
  SAFE_TYPES.includes(issue.issue_type);

const isPending = (issue: Issue) =>
  String(issue.status || 'PENDING').toLowerCase() === 'pending';

const isApproved = (issue: Issue) =>
  String(issue.status || '').toLowerCase() === 'approve';

const isQuarantined = (issue: Issue) =>
  String(issue.status || '').toLowerCase() === 'quarantine';

const readable = (value: string) =>
  String(value || '')
    .replaceAll('_', ' ')
    .toLowerCase()
    .replace(/\b\w/g, (letter) => letter.toUpperCase());

function parseEvidence(value: string) {
  try {
    return JSON.stringify(JSON.parse(value || '{}'), null, 2);
  } catch {
    return value || 'No score evidence available.';
  }
}

export default function App() {
  const [tab, setTab] = useState('Overview');

  const [health, setHealth] = useState<any>(null);
  const [overview, setOverview] = useState<any>({});
  const [runs, setRuns] = useState<Run[]>([]);
  const [selected, setSelected] = useState('');

  const [run, setRun] = useState<Run | null>(null);
  const [issues, setIssues] = useState<Issue[]>([]);
  const [profiles, setProfiles] = useState<Profile[]>([]);
  const [results, setResults] = useState<any>(null);
  const [audit, setAudit] = useState<any[]>([]);

  const [file, setFile] = useState<File | null>(null);
  const [busy, setBusy] = useState(false);
  const [diagBusy, setDiagBusy] = useState(false);

  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  const [diag, setDiag] = useState<any>(null);
  const [filter, setFilter] = useState('All');

  const loadRun = async (id: string) => {
    setSelected(id);
    setError('');

    try {
      const [runData, issueData, profileData, auditData] =
        await Promise.all([
          api(`/api/runs/${id}`),
          api(`/api/runs/${id}/issues`),
          api(`/api/runs/${id}/profile`),
          api(`/api/runs/${id}/audit`),
        ]);

      setRun(runData);
      setIssues(issueData);
      setProfiles(profileData);
      setAudit(auditData);
      setResults(null);
    } catch (err: any) {
      setError(err.message);
    }
  };

  const refresh = async () => {
    try {
      const [healthData, overviewData, runData] = await Promise.all([
        api('/api/health'),
        api('/api/overview'),
        api('/api/runs'),
      ]);

      setHealth(healthData);
      setOverview(overviewData);
      setRuns(runData);

      if (selected) {
        await loadRun(selected);
      }
    } catch (err: any) {
      setError(err.message);
    }
  };

  useEffect(() => {
    refresh();
  }, []);

  useEffect(() => {
    if (
      selected &&
      (run?.status === 'QUEUED' || run?.status === 'RUNNING')
    ) {
      const timer = setInterval(() => {
        refresh();
      }, 12000);

      return () => clearInterval(timer);
    }
  }, [selected, run?.status]);

  const upload = async () => {
    if (!file) return;

    setBusy(true);
    setError('');
    setMessage('Uploading source file to Unity Catalog…');

    try {
      const formData = new FormData();
      formData.append('file', file);

      const data = await api('/api/runs/upload', {
        method: 'POST',
        body: formData,
      });

      setMessage(
        `Dataset submitted to Databricks. Job run ${data.job_run_id}.`
      );

      setFile(null);
      await refresh();
      await loadRun(data.run_id);
      setTab('Workspace');
    } catch (err: any) {
      setError(err.message);
      setMessage('');
    } finally {
      setBusy(false);
    }
  };

  const saveDecision = async (
    issue: Issue,
    action: string,
    rationale?: string
  ) => {
    if (!selected) return;

    await api(`/api/runs/${selected}/decisions`, {
      method: 'POST',
      body: JSON.stringify({
        issue_id: issue.issue_id,
        action,
        rationale:
          rationale ||
          `Decision recorded in AutoClean Studio: ${action}`,
      }),
    });
  };

  /*
   * This action only records approval for the two cleaning operations
   * currently implemented by the Databricks processing notebook.
   * It does not execute Spark transformations.
   */
  const approveSafeFixes = async () => {
    if (!selected || busy) return;

    const pendingSafe = issues.filter(
      (issue) => isSafeIssue(issue) && isPending(issue)
    );

    if (pendingSafe.length === 0) {
      setMessage(
        'There are no new safe recommendations waiting for approval.'
      );
      return;
    }

    setBusy(true);
    setError('');
    setMessage('');

    try {
      for (const issue of pendingSafe) {
        await saveDecision(
          issue,
          'approve',
          'Approved through the Cleaning Plan. This issue belongs to a currently supported safe transformation.'
        );
      }

      await loadRun(selected);

      setMessage(
        `${pendingSafe.length} safe cleaning recommendation(s) approved. They are ready for Databricks execution.`
      );
    } catch (err: any) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  };

  /*
   * The existing backend executes all decisions explicitly recorded
   * for this run. This includes approved safe transformations and
   * any approved quarantine decisions.
   */
  const execute = async () => {
    if (!selected || busy) return;

    const approvedCount = issues.filter(
      (issue) => isApproved(issue) || isQuarantined(issue)
    ).length;

    if (approvedCount === 0) {
      setError(
        'Nothing is approved for execution yet. Approve a supported cleaning action or quarantine a missing-value issue first.'
      );
      return;
    }

    const confirmed = window.confirm(
      'Submit the approved cleaning and quarantine decisions to Databricks? The Spark Job will process the original source file and save the results in Delta Lake.'
    );

    if (!confirmed) return;

    setBusy(true);
    setError('');
    setMessage('');

    try {
      const data = await api(`/api/runs/${selected}/execute`, {
        method: 'POST',
        body: JSON.stringify({ confirm: true }),
      });

      setMessage(
        `Databricks cleaning job submitted. Job run ${data.job_run_id}.`
      );

      await refresh();
    } catch (err: any) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  };

  const decision = async (issue: Issue, action: string) => {
    setBusy(true);
    setError('');
    setMessage('');

    try {
      await saveDecision(issue, action);
      await loadRun(selected);

      setMessage(
        `${readable(action)} saved for ${issue.column_name} · ${readable(issue.issue_type)}.`
      );
    } catch (err: any) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  };

  const openResults = async () => {
    if (!selected) return;

    try {
      const data = await api(`/api/runs/${selected}/results`);
      setResults(data);
      setTab('Results');
    } catch (err: any) {
      setError(err.message);
    }
  };

  const runDiagnostics = async () => {
    setDiagBusy(true);
    setError('');

    try {
      setDiag(await api('/api/diagnostics'));
    } catch (err: any) {
      setError(err.message);
    } finally {
      setDiagBusy(false);
    }
  };

  const safeIssues = useMemo(
    () => issues.filter(isSafeIssue),
    [issues]
  );

  const reviewIssues = useMemo(
    () => issues.filter((issue) => !isSafeIssue(issue)),
    [issues]
  );

  const filteredReviewIssues = useMemo(
    () =>
      reviewIssues.filter(
        (issue) =>
          filter === 'All' || issue.severity === filter
      ),
    [reviewIssues, filter]
  );

  const pendingSafeCount = safeIssues.filter(isPending).length;

  const approvedActionCount = issues.filter(
    (issue) => isApproved(issue) || isQuarantined(issue)
  ).length;

  const nav = [
    ['Overview', Gauge],
    ['Workspace', Layers3],
    ['Cleaning Plan', Sparkles],
    ['Review Queue', ClipboardList],
    ['Results', FileCheck2],
    ['Audit History', History],
  ] as const;

  const pageDescription: Record<string, string> = {
    Overview:
      'Monitor datasets, processing activity and data quality.',
    Workspace:
      'Upload datasets and inspect Spark-generated profiles.',
    'Cleaning Plan':
      'Review and prepare the safe cleaning operations supported by AutoClean.',
    'Review Queue':
      'Investigate uncertain or high-risk data quality findings.',
    Results:
      'Inspect cleaned records, quarantined rows and validation evidence.',
    'Audit History':
      'Track decisions and processing events for the selected dataset.',
  };

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brandmark">
            <Sparkles size={19} />
          </div>
          <div>
            <b>AutoClean</b>
            <small>STUDIO · DATA QUALITY</small>
          </div>
        </div>

        <div className="workspace">
          <span className="dot" /> WORKSPACE
          <b>WORKSPACE / AUTOCLEAN</b>
        </div>

        <nav>
          {nav.map(([name, Icon]) => (
            <button
              key={name}
              className={tab === name ? 'active' : ''}
              onClick={() => setTab(name)}
            >
              <Icon size={17} />
              {name}

              {name === 'Cleaning Plan' &&
                pendingSafeCount > 0 && (
                  <em>{pendingSafeCount}</em>
                )}

              {name === 'Review Queue' &&
                reviewIssues.filter(isPending).length > 0 && (
                  <em>
                    {reviewIssues.filter(isPending).length}
                  </em>
                )}
            </button>
          ))}
        </nav>

        <div className="sidebottom">
          <div className="sidecard">
            <ShieldCheck size={17} />
            <div>
              <b>Risk-aware cleaning</b>
              <small>Safe fixes separated from uncertain cases</small>
            </div>
          </div>

          <div className="userline">
            <div className="avatar">AC</div>
            <div>
              <b>AutoClean Workspace</b>
              <small>Databricks-connected</small>
            </div>
            <span className="green-dot" />
          </div>
        </div>
      </aside>

      <main className="main">
        <header className="topbar">
          <div className="crumb">
            PROJECTS <ChevronRight size={13} />
            <b>AUTOCLEAN STUDIO</b>
          </div>

          <div className="topright">
            <span
              className={`connection ${
                health?.databricks_configured ? 'ok' : 'warn'
              }`}
            >
              <span />
              {health?.databricks_configured
                ? 'DATABRICKS CONNECTED'
                : 'DATABRICKS NOT CONFIGURED'}
            </span>

            <button
              className="iconbtn"
              onClick={refresh}
              title="Refresh"
            >
              <RefreshCw size={16} />
            </button>
          </div>
        </header>

        <div className="content">
          <div className="pagehead">
            <div>
              <div className="eyebrow">
                DATA QUALITY MANAGEMENT / {tab.toUpperCase()}
              </div>

              <h1>
                {tab === 'Overview'
                  ? 'Your data quality command center'
                  : tab}
              </h1>

              <p>{pageDescription[tab]}</p>
            </div>

            <div className="headactions">
              <button className="btn ghost" onClick={refresh}>
                <RefreshCw size={15} />
                Refresh
              </button>

              <button
                className="btn primary"
                onClick={() => setTab('Workspace')}
              >
                <UploadCloud size={16} />
                New dataset
              </button>
            </div>
          </div>

          {error && (
            <div className="alert error">
              <AlertTriangle size={17} />
              <span>{error}</span>
              <button onClick={() => setError('')}>×</button>
            </div>
          )}

          {message && (
            <div className="alert success">
              <BadgeCheck size={17} />
              <span>{message}</span>
              <button onClick={() => setMessage('')}>×</button>
            </div>
          )}

          {/* OVERVIEW */}
          {tab === 'Overview' && (
            <>
              <div className="metricgrid">
                <Metric
                  icon={<Database />}
                  label="TOTAL RUNS"
                  value={fmt(overview.runs?.total_runs)}
                  sub="Datasets submitted"
                />

                <Metric
                  icon={<BadgeCheck />}
                  label="COMPLETED RUNS"
                  value={fmt(overview.runs?.completed_runs)}
                  sub="Finished successfully"
                />

                <Metric
                  icon={<AlertTriangle />}
                  label="QUALITY ISSUES"
                  value={fmt(overview.issues?.total_issues)}
                  sub={`${fmt(overview.issues?.high_issues)} high impact`}
                  tone="amber"
                />

                <Metric
                  icon={<Activity />}
                  label="AUDIT EVENTS"
                  value={fmt(overview.audit?.audit_events)}
                  sub="Recorded actions"
                />
              </div>

              <div className="grid2">
                <section className="panel">
                  <div className="panelhead">
                    <div>
                      <h3>Recent datasets</h3>
                      <p>Your latest profiling and cleaning runs</p>
                    </div>

                    <button
                      className="textbtn"
                      onClick={() => setTab('Workspace')}
                    >
                      View workspace <ChevronRight size={14} />
                    </button>
                  </div>

                  {runs.length === 0 ? (
                    <Empty
                      title="No datasets yet"
                      text="Upload your first CSV to begin profiling with Databricks Spark."
                      action={() => setTab('Workspace')}
                    />
                  ) : (
                    <div className="runlist">
                      {runs.slice(0, 6).map((item) => (
                        <RunRow
                          key={item.run_id}
                          r={item}
                          onClick={() => {
                            loadRun(item.run_id);
                            setTab('Workspace');
                          }}
                        />
                      ))}
                    </div>
                  )}
                </section>

                <section className="panel">
                  <div className="panelhead">
                    <div>
                      <h3>AutoClean workflow</h3>
                      <p>From raw data to validated outputs</p>
                    </div>
                    <Workflow size={19} className="muted" />
                  </div>

                  <div className="pipeline">
                    {[
                      ['01', 'Ingest', 'Preserve the original CSV'],
                      ['02', 'Profile', 'Analyze columns with PySpark'],
                      ['03', 'Detect', 'Identify quality issues'],
                      ['04', 'Plan', 'Separate safe and uncertain fixes'],
                      ['05', 'Execute', 'Run approved Spark operations'],
                      ['06', 'Validate', 'Store outputs and audit evidence'],
                    ].map(([number, title, subtitle]) => (
                      <div className="pipeitem" key={number}>
                        <div className="pipenum">{number}</div>
                        <div>
                          <b>{title}</b>
                          <small>{subtitle}</small>
                        </div>
                      </div>
                    ))}
                  </div>
                </section>
              </div>

              <section className="panel syscheck">
                <div className="panelhead">
                  <div>
                    <h3>System check</h3>
                    <p>
                      Verify the warehouse, Delta tables, volume and
                      processing job.
                    </p>
                  </div>

                  <button
                    className="btn ghost"
                    disabled={diagBusy}
                    onClick={runDiagnostics}
                  >
                    {diagBusy ? (
                      <LoaderCircle className="spin" size={15} />
                    ) : (
                      <ShieldCheck size={15} />
                    )}
                    Run check
                  </button>
                </div>

                {diag ? (
                  <div className="checklist">
                    {diag.checks.map((check: any) => (
                      <div
                        className={`checkrow ${
                          check.ok ? 'pass' : 'fail'
                        }`}
                        key={check.name}
                      >
                        <span className="checkmark">
                          {check.ok ? 'PASS' : 'FAIL'}
                        </span>

                        <div>
                          <b>{check.name}</b>
                          <small>{check.detail}</small>
                          {!check.ok && check.fix && (
                            <em>Fix: {check.fix}</em>
                          )}
                        </div>
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="empty small">
                    Run the check to verify your Databricks setup.
                  </div>
                )}
              </section>

              <section className="notice">
                <div className="noticeicon">
                  <ShieldCheck size={20} />
                </div>
                <div>
                  <b>Cleaning decisions are risk-aware</b>
                  <p>
                    AutoClean currently executes whitespace trimming,
                    exact-duplicate removal and explicitly approved
                    quarantine rules. Outliers and negative financial
                    values are flagged for investigation, not
                    automatically changed.
                  </p>
                </div>
              </section>
            </>
          )}

          {/* WORKSPACE */}
          {tab === 'Workspace' && (
            <>
              <div className="uploadpanel">
                <div className="uploadcopy">
                  <div className="uploadicon">
                    <UploadCloud size={22} />
                  </div>

                  <div>
                    <h3>Upload a dataset</h3>
                    <p>
                      CSV files up to 50 MB. The original file is stored
                      in your Unity Catalog Volume.
                    </p>
                  </div>
                </div>

                <div className="uploadcontrols">
                  <label className="filepick">
                    <input
                      type="file"
                      accept=".csv,text/csv"
                      onChange={(event) =>
                        setFile(event.target.files?.[0] || null)
                      }
                    />
                    <FileSpreadsheet size={16} />
                    {file ? file.name : 'Choose CSV file'}
                  </label>

                  <button
                    className="btn primary"
                    disabled={!file || busy}
                    onClick={upload}
                  >
                    {busy ? (
                      <LoaderCircle className="spin" size={16} />
                    ) : (
                      <ArrowUpFromLine size={16} />
                    )}
                    Analyze with Spark
                  </button>
                </div>
              </div>

              <div className="workspacegrid">
                <section className="panel">
                  <div className="panelhead">
                    <div>
                      <h3>Dataset runs</h3>
                      <p>Processing status and profiling summaries</p>
                    </div>

                    <span className="count">
                      {runs.length} RUNS
                    </span>
                  </div>

                  {runs.length === 0 ? (
                    <Empty
                      title="Your workspace is empty"
                      text="Upload a CSV above. Databricks will profile it and generate quality recommendations."
                    />
                  ) : (
                    <div className="runlist">
                      {runs.map((item) => (
                        <RunRow
                          key={item.run_id}
                          r={item}
                          active={selected === item.run_id}
                          onClick={() => loadRun(item.run_id)}
                        />
                      ))}
                    </div>
                  )}
                </section>

                <section className="panel detailpanel">
                  <div className="panelhead">
                    <div>
                      <h3>Selected dataset</h3>
                      <p>
                        {run
                          ? run.dataset_name
                          : 'Choose a run to inspect its details'}
                      </p>
                    </div>

                    {run && <Status value={run.status} />}
                  </div>

                  {run ? (
                    <>
                      <div className="runmeta">
                        <div>
                          <small>RUN ID</small>
                          <b>{short(run.run_id)}</b>
                        </div>

                        <div>
                          <small>ROWS</small>
                          <b>{fmt(run.row_count)}</b>
                        </div>

                        <div>
                          <small>ISSUES</small>
                          <b>{fmt(run.issue_count)}</b>
                        </div>
                      </div>

                      {run.status === 'FAILED' && (
                        <div className="alert error">
                          <AlertTriangle size={17} />
                          {run.error_message ||
                            'The Databricks job failed. Check the job run in Databricks.'}
                        </div>
                      )}

                      {(run.status === 'QUEUED' ||
                        run.status === 'RUNNING') && (
                        <div className="alert success">
                          <LoaderCircle
                            className="spin"
                            size={17}
                          />
                          Databricks is processing this run. This page
                          refreshes automatically.
                        </div>
                      )}

                      <div className="detailactions">
                        <button
                          className="btn ghost"
                          onClick={() => setTab('Cleaning Plan')}
                        >
                          Cleaning plan <ChevronRight size={14} />
                        </button>

                        <button
                          className="btn ghost"
                          onClick={() => setTab('Review Queue')}
                        >
                          Review queue <ChevronRight size={14} />
                        </button>

                        <button
                          className="btn ghost"
                          onClick={openResults}
                        >
                          Results <ChevronRight size={14} />
                        </button>
                      </div>

                      <h4>Column profile</h4>

                      <div className="tablewrap">
                        <table>
                          <thead>
                            <tr>
                              <th>Column</th>
                              <th>Type</th>
                              <th>Missing</th>
                              <th>Unique</th>
                            </tr>
                          </thead>

                          <tbody>
                            {profiles.map((profile) => (
                              <tr key={profile.column_name}>
                                <td>
                                  <b>{profile.column_name}</b>
                                </td>
                                <td>
                                  <span className="datatype">
                                    {profile.data_type}
                                  </span>
                                </td>
                                <td>
                                  <span
                                    className={
                                      profile.null_share > 0.1
                                        ? 'badtext'
                                        : ''
                                    }
                                  >
                                    {(profile.null_share * 100).toFixed(1)}%
                                  </span>
                                </td>
                                <td>{fmt(profile.distinct_count)}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    </>
                  ) : (
                    <div className="emptydetail">
                      <Database size={30} />
                      <b>No dataset selected</b>
                      <span>Choose a run from the list.</span>
                    </div>
                  )}
                </section>
              </div>
            </>
          )}

          {/* CLEANING PLAN */}
          {tab === 'Cleaning Plan' && (
            <>
              {!selected ? (
                <Empty
                  title="Select a dataset first"
                  text="Open Workspace and select a profiled dataset to generate its cleaning plan."
                  action={() => setTab('Workspace')}
                />
              ) : (
                <>
                  <section className="planintro">
                    <div className="planintroicon">
                      <Sparkles size={21} />
                    </div>

                    <div>
                      <h3>
                        {run?.dataset_name || 'Cleaning plan'}
                      </h3>
                      <p>
                        AutoClean separates transformations that are
                        currently safe to execute from issues that need
                        investigation.
                      </p>
                    </div>

                    {run && <Status value={run.status} />}
                  </section>

                  <div className="metricgrid planmetrics">
                    <Metric
                      icon={<BadgeCheck />}
                      label="SAFE RECOMMENDATIONS"
                      value={safeIssues.length}
                      sub="Whitespace and exact duplicates"
                    />

                    <Metric
                      icon={<Sparkles />}
                      label="WAITING FOR APPROVAL"
                      value={pendingSafeCount}
                      sub="Safe actions not yet approved"
                    />

                    <Metric
                      icon={<ShieldCheck />}
                      label="ALREADY APPROVED"
                      value={safeIssues.filter(isApproved).length}
                      sub="Ready for Spark execution"
                    />

                    <Metric
                      icon={<ClipboardList />}
                      label="NEEDS INVESTIGATION"
                      value={reviewIssues.length}
                      sub="Kept outside automatic cleaning"
                      tone="amber"
                    />
                  </div>

                  <section className="panel">
                    <div className="panelhead">
                      <div>
                        <h3>Safe cleaning operations</h3>
                        <p>
                          Only operations implemented in the current
                          Databricks processing notebook appear here.
                        </p>
                      </div>

                      <span className="count">
                        {safeIssues.length} ITEMS
                      </span>
                    </div>

                    {safeIssues.length === 0 ? (
                      <Empty
                        title="No safe cleaning actions detected"
                        text="This dataset has no whitespace or exact-duplicate recommendations."
                      />
                    ) : (
                      <div className="planlist">
                        {safeIssues.map((issue) => (
                          <article
                            className="planitem"
                            key={issue.issue_id}
                          >
                            <div className="planitemicon">
                              <BadgeCheck size={18} />
                            </div>

                            <div className="planitembody">
                              <div className="planitemtitle">
                                <b>
                                  {readable(issue.issue_type)}
                                </b>
                                <span
                                  className={`decisionstatus ${String(
                                    issue.status
                                  ).toLowerCase()}`}
                                >
                                  {readable(issue.status)}
                                </span>
                              </div>

                              <p>{issue.explanation}</p>

                              <div className="planmetadata">
                                <span>
                                  Column: <b>{issue.column_name}</b>
                                </span>
                                <span>
                                  Affected: <b>{fmt(issue.affected_count)}</b>
                                </span>
                                <span>
                                  Impact: <b>{Number(issue.impact_score || 0).toFixed(0)}/100</b>
                                </span>
                              </div>

                              <div className="planrecommendation">
                                <Sparkles size={14} />
                                {readable(issue.recommendation)}
                              </div>
                            </div>

                            <div className="planitemaction">
                              {isApproved(issue) ? (
                                <span className="approvedlabel">
                                  <BadgeCheck size={14} />
                                  Approved
                                </span>
                              ) : (
                                <span className="pendinglabel">
                                  Awaiting approval
                                </span>
                              )}
                            </div>
                          </article>
                        ))}
                      </div>
                    )}

                    <div className="planfooter">
                      <div>
                        <b>Prepare safe fixes</b>
                        <small>
                          Records approval for pending whitespace and
                          exact-duplicate recommendations. This step
                          does not change the dataset.
                        </small>
                      </div>

                      <button
                        className="btn primary"
                        disabled={
                          busy ||
                          pendingSafeCount === 0 ||
                          !['PROFILED', 'COMPLETED'].includes(
                            run?.status || ''
                          )
                        }
                        onClick={approveSafeFixes}
                      >
                        {busy ? (
                          <LoaderCircle className="spin" size={15} />
                        ) : (
                          <BadgeCheck size={15} />
                        )}
                        Approve safe fixes
                      </button>
                    </div>
                  </section>

                  <section className="notice">
                    <div className="noticeicon">
                      <ShieldCheck size={20} />
                    </div>
                    <div>
                      <b>Why are these actions separated?</b>
                      <p>
                        Trimming surrounding whitespace and removing
                        exact duplicate rows are supported by the
                        current processing notebook. Missing-value
                        imputation, outlier deletion and financial
                        corrections are not silently performed.
                      </p>
                    </div>
                  </section>

                  <div className="executebar">
                    <div>
                      <b>Execute approved actions on Databricks</b>
                      <small>
                        {approvedActionCount} approved decision(s)
                        currently recorded for this run. Execution
                        also includes any previously approved
                        quarantine decisions.
                      </small>
                    </div>

                    <button
                      className="btn primary"
                      disabled={
                        busy ||
                        approvedActionCount === 0 ||
                        !['PROFILED', 'COMPLETED'].includes(
                          run?.status || ''
                        )
                      }
                      onClick={execute}
                    >
                      <Play size={15} />
                      Execute on Databricks
                    </button>
                  </div>
                </>
              )}
            </>
          )}

          {/* REVIEW QUEUE */}
          {tab === 'Review Queue' && (
            <>
              <div className="decisionbanner">
                <div>
                  <b>
                    {run
                      ? `Investigating ${run.dataset_name}`
                      : 'Select a dataset first'}
                  </b>
                  <p>
                    These findings are not automatically changed.
                    Review the evidence before deciding what to do.
                  </p>
                </div>

                <div className="filtertabs">
                  {['All', 'HIGH', 'MEDIUM', 'LOW'].map((value) => (
                    <button
                      className={
                        filter === value ? 'chosen' : ''
                      }
                      onClick={() => setFilter(value)}
                      key={value}
                    >
                      {value}
                    </button>
                  ))}
                </div>
              </div>

              {!selected ? (
                <Empty
                  title="No dataset selected"
                  text="Open Workspace and select a dataset first."
                  action={() => setTab('Workspace')}
                />
              ) : filteredReviewIssues.length === 0 ? (
                <Empty
                  title="No issues in this review group"
                  text="There are no uncertain issues matching this filter."
                />
              ) : (
                <>
                  <div className="reviewnotice">
                    <ShieldCheck size={17} />
                    <span>
                      These issues are intentionally excluded from
                      automatic cleaning. Some can be quarantined,
                      while others should remain under investigation.
                    </span>
                  </div>

                  <div className="issuegrid">
                    {filteredReviewIssues.map((issue) => (
                      <article
                        className="issuecard"
                        key={issue.issue_id}
                      >
                        <div className="issuehead">
                          <span
                            className={`severity ${String(
                              issue.severity
                            ).toLowerCase()}`}
                          >
                            {issue.severity} IMPACT
                          </span>

                          <span
                            className={`decisionstatus ${String(
                              issue.status
                            ).toLowerCase()}`}
                          >
                            {readable(issue.status)}
                          </span>
                        </div>

                        <h3>{readable(issue.issue_type)}</h3>

                        <div className="issuecolumn">
                          COLUMN <b>{issue.column_name}</b>
                        </div>

                        <p>{issue.explanation}</p>

                        <details className="evidence">
                          <summary>
                            How were these scores calculated?
                          </summary>
                          <pre>{parseEvidence(issue.score_evidence)}</pre>
                        </details>

                        <div className="scoregrid">
                          <Score
                            label="SUITABILITY"
                            value={issue.suitability_score}
                          />

                          <Score
                            label="IMPACT"
                            value={issue.impact_score}
                          />

                          <div className="score">
                            <small>AFFECTED</small>
                            <b>{fmt(issue.affected_count)}</b>
                            <span>
                              {(issue.affected_share * 100).toFixed(1)}%
                              of rows
                            </span>
                          </div>
                        </div>

                        <div className="recommendation">
                          <Sparkles size={15} />
                          <div>
                            <small>SYSTEM RECOMMENDATION</small>
                            <b>
                              {readable(issue.recommendation)}
                            </b>
                          </div>
                        </div>

                        <div className="reviewexplanation">
                          {issue.issue_type === 'MISSING_VALUES'
                            ? 'Missing values require a context-specific treatment. You may quarantine affected rows, but automatic imputation is not currently implemented.'
                            : issue.issue_type === 'IQR_OUTLIERS'
                              ? 'Statistical outliers may be valid observations. AutoClean flags them for investigation and does not delete them.'
                              : issue.issue_type === 'NEGATIVE_FINANCIAL_VALUES'
                                ? 'Negative financial values may indicate data errors or legitimate reversals. Investigate the business meaning before changing records.'
                                : 'This finding is not part of the currently supported automatic cleaning operations.'}
                        </div>

                        <div className="issueactions">
                          <button
                            className="btn tiny ghost"
                            disabled={busy}
                            onClick={() => decision(issue, 'reject')}
                          >
                            Reject recommendation
                          </button>

                          <button
                            className="btn tiny ghost"
                            disabled={busy}
                            onClick={() => decision(issue, 'review')}
                          >
                            Needs investigation
                          </button>

                          {issue.issue_type === 'MISSING_VALUES' && (
                            <button
                              className="btn tiny danger"
                              disabled={busy}
                              onClick={() =>
                                decision(issue, 'quarantine')
                              }
                            >
                              Quarantine rows
                            </button>
                          )}
                        </div>
                      </article>
                    ))}
                  </div>
                </>
              )}
            </>
          )}

          {/* RESULTS */}
          {tab === 'Results' && (
            <>
              {!selected ? (
                <Empty
                  title="No run selected"
                  text="Select a dataset in Workspace."
                  action={() => setTab('Workspace')}
                />
              ) : (
                <>
                  <div className="resultshead">
                    <div>
                      <h3>Cleaning output</h3>
                      <p>
                        Results are stored in Delta Lake and linked
                        to the original run.
                      </p>
                    </div>

                    <button
                      className="btn primary"
                      onClick={openResults}
                    >
                      <RefreshCw size={15} />
                      Load results
                    </button>
                  </div>

                  {results ? (
                    <>
                      <div className="metricgrid compact">
                        <Metric
                          icon={<FileCheck2 />}
                          label="CLEANED ROWS"
                          value={fmt(
                            results.validation?.cleaned_rows
                          )}
                          sub="Persisted in Delta"
                        />

                        <Metric
                          icon={<AlertTriangle />}
                          label="QUARANTINED"
                          value={fmt(
                            results.validation?.quarantined_rows
                          )}
                          sub="Held for review"
                          tone="amber"
                        />

                        <Metric
                          icon={<Layers3 />}
                          label="DUPLICATES REMOVED"
                          value={fmt(
                            results.validation?.duplicate_rows_removed
                          )}
                          sub="Exact matches only"
                        />

                        <Metric
                          icon={<ShieldCheck />}
                          label="OUTLIERS DELETED"
                          value="0"
                          sub="Flag-only approach"
                        />
                      </div>

                      <section className="panel">
                        <div className="panelhead">
                          <div>
                            <h3>Cleaned records</h3>
                            <p>
                              JSON preview · first{' '}
                              {results.cleaned?.length || 0} rows
                            </p>
                          </div>

                          <a
                            className="downloadlink"
                            href={`/api/runs/${selected}/export?kind=cleaned`}
                          >
                            <ArrowDownToLine size={14} />
                            Export CSV
                          </a>
                        </div>

                        <JsonRows rows={results.cleaned} />
                      </section>

                      <section className="panel">
                        <div className="panelhead">
                          <div>
                            <h3>Quarantined records</h3>
                            <p>
                              Rows held under approved quarantine
                              rules
                            </p>
                          </div>

                          <a
                            className="downloadlink"
                            href={`/api/runs/${selected}/export?kind=quarantine`}
                          >
                            <ArrowDownToLine size={14} />
                            Export CSV
                          </a>
                        </div>

                        <JsonRows rows={results.quarantine} />
                      </section>

                      <section className="panel">
                        <h3>Validation evidence</h3>
                        <pre className="jsonbox">
                          {results.validation?.validation_json ||
                            'No validation report yet.'}
                        </pre>
                      </section>
                    </>
                  ) : (
                    <Empty
                      title="Results not loaded"
                      text="Load the results after the Databricks processing job completes."
                      action={openResults}
                    />
                  )}
                </>
              )}
            </>
          )}

          {/* AUDIT HISTORY */}
          {tab === 'Audit History' && (
            <>
              {!selected ? (
                <Empty
                  title="Select a run"
                  text="Open Workspace and select a dataset to inspect its audit history."
                  action={() => setTab('Workspace')}
                />
              ) : (
                <section className="panel">
                  <div className="panelhead">
                    <div>
                      <h3>Run audit trail</h3>
                      <p>
                        Events recorded in the Delta audit table
                      </p>
                    </div>

                    <span className="count">
                      {audit.length} EVENTS
                    </span>
                  </div>

                  {audit.length === 0 ? (
                    <Empty
                      title="No events yet"
                      text="Upload and process a dataset to create audit events."
                    />
                  ) : (
                    <div className="timeline">
                      {audit.map((item, index) => (
                        <div className="event" key={index}>
                          <div className="eventdot" />

                          <div>
                            <b>{readable(item.event_type)}</b>
                            <small>
                              {item.actor} ·{' '}
                              {new Date(
                                item.created_at
                              ).toLocaleString()}
                            </small>
                            <pre>{item.details}</pre>
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </section>
              )}
            </>
          )}

          <footer>
            <span>
              AutoClean Studio <b>v1.0.0</b>
            </span>

            <span>
              SPARK PROCESSING <b>·</b> DELTA LAKE <b>·</b>{' '}
              RISK-AWARE CLEANING
            </span>
          </footer>
        </div>
      </main>
    </div>
  );
}

function Metric({
  icon,
  label,
  value,
  sub,
  tone = '',
}: any) {
  return (
    <div className="metric">
      <div className={`metricicon ${tone}`}>{icon}</div>
      <div>
        <small>{label}</small>
        <strong>{value}</strong>
        <span>{sub}</span>
      </div>
    </div>
  );
}

function Status({ value }: any) {
  return (
    <span className={`status ${String(value).toLowerCase()}`}>
      {value}
    </span>
  );
}

function RunRow({ r, onClick, active }: any) {
  return (
    <button
      className={`runrow ${active ? 'selected' : ''}`}
      onClick={onClick}
    >
      <div className="fileicon">
        <FileSpreadsheet size={17} />
      </div>

      <div className="runname">
        <b>{r.dataset_name}</b>
        <small>
          {new Date(r.created_at).toLocaleString()} · {short(r.run_id)}
        </small>
      </div>

      <div className="runstats">
        <b>{fmt(r.row_count)}</b>
        <small>rows</small>
      </div>

      <div className="runstats">
        <b>{fmt(r.issue_count)}</b>
        <small>issues</small>
      </div>

      <Status value={r.status} />
      <ChevronRight size={15} className="muted" />
    </button>
  );
}

function Empty({ title, text, action }: any) {
  return (
    <div className="empty">
      <div className="emptyicon">
        <Database size={21} />
      </div>

      <b>{title}</b>
      <span>{text}</span>

      {action && (
        <button className="btn ghost" onClick={action}>
          Continue <ChevronRight size={14} />
        </button>
      )}
    </div>
  );
}

function Score({ label, value }: any) {
  const score = Math.max(
    0,
    Math.min(100, Number(value || 0))
  );

  return (
    <div className="score">
      <small>{label}</small>
      <b>
        {score.toFixed(0)}
        <i>/100</i>
      </b>

      <div className="meter">
        <span style={{ width: `${score}%` }} />
      </div>
    </div>
  );
}

function JsonRows({ rows }: any) {
  return (
    <div className="tablewrap">
      <table>
        <thead>
          <tr>
            <th>Row</th>
            <th>Record JSON</th>
            <th>Reason</th>
          </tr>
        </thead>

        <tbody>
          {(rows || []).map((row: any) => (
            <tr key={row.row_number}>
              <td>{row.row_number}</td>
              <td>
                <code>{row.record_json}</code>
              </td>
              <td>{row.quarantine_reason || '—'}</td>
            </tr>
          ))}
        </tbody>
      </table>

      {(!rows || rows.length === 0) && (
        <div className="empty small">
          No records to display.
        </div>
      )}
    </div>
  );
}
