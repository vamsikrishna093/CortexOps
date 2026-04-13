import { useEffect, useMemo, useState } from 'react';

type HealthResponse = {
  status: string;
  environment: string;
  components: {
    redis: string;
    postgres: string;
  };
};

type SplunkProbe = {
  search_name: string;
  sid: string;
  result_count: number;
  results: Array<Record<string, string>>;
};

type AgentSignal = {
  event_type: string;
  source: string;
  search_name: string;
  sid: string;
  service: string;
  severity: string;
  node: string;
  agent: string;
  stage: string;
  message: string;
  details: Record<string, unknown>;
  created_at: string;
};

type PipelineAlert = {
  event_type: string;
  source: string;
  search_name: string;
  sid: string;
  created_at: string;
  stream_id?: string | null;
  alert: {
    service: string;
    severity: string;
    timestamp: string;
    metrics: {
      latency: number;
      error_rate: number;
      traffic: number;
    };
  };
  insight: {
    summary: string;
    root_cause: string;
    action: string;
  };
  orchestrated_action: {
    agent: string;
    action: string;
    reason: string;
  };
};

type RunResult = {
  search_name: string;
  sid: string;
  processed_metrics: number;
  alert_count: number;
};

type ConnectionState = 'connecting' | 'open' | 'closed';
type NodeState = 'idle' | 'running' | 'completed';

type WorkflowNode = {
  key: string;
  label: string;
  caption: string;
};

const apiBaseUrl = import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8001';
const wsBaseUrl = import.meta.env.VITE_WS_BASE_URL ?? 'ws://127.0.0.1:8001';

const workflowNodes: WorkflowNode[] = [
  {
    key: 'summarize_alert',
    label: 'Summarize Agent',
    caption: 'Turns raw alert conditions into an LLM-readable summary.',
  },
  {
    key: 'orchestrator_agent',
    label: 'Orchestrator Agent',
    caption: 'Chooses the next specialist and action based on the summary.',
  },
  {
    key: 'network_agent',
    label: 'Network Agent',
    caption: 'Handles dependency, network, and downstream failure signals.',
  },
  {
    key: 'compute_agent',
    label: 'Compute Agent',
    caption: 'Handles scale-up, saturation, and runtime pressure decisions.',
  },
  {
    key: 'storage_agent',
    label: 'Storage Agent',
    caption: 'Handles storage and database bottleneck decisions.',
  },
  {
    key: 'build_event',
    label: 'Event Builder',
    caption: 'Publishes the final alert payload for operators and automations.',
  },
];

function formatTimestamp(value: string | undefined): string {
  if (!value) {
    return 'Waiting';
  }
  return new Date(value).toLocaleTimeString([], {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}

function toPercent(value: number): string {
  return `${(value * 100).toFixed(2)}%`;
}

async function fetchJson<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${apiBaseUrl}${path}`, init);
  if (!response.ok) {
    throw new Error(`Request failed for ${path}: ${response.status}`);
  }
  return (await response.json()) as T;
}

export default function App() {
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [splunkProbe, setSplunkProbe] = useState<SplunkProbe | null>(null);
  const [signals, setSignals] = useState<AgentSignal[]>([]);
  const [alerts, setAlerts] = useState<PipelineAlert[]>([]);
  const [runResult, setRunResult] = useState<RunResult | null>(null);
  const [isRunning, setIsRunning] = useState(false);
  const [signalSocketState, setSignalSocketState] = useState<ConnectionState>('connecting');
  const [alertSocketState, setAlertSocketState] = useState<ConnectionState>('connecting');
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    void hydrateDashboard();

    const signalSocket = new WebSocket(`${wsBaseUrl}/ws/signals`);
    signalSocket.onopen = () => {
      setSignalSocketState('open');
      signalSocket.send('subscribe');
    };
    signalSocket.onmessage = (event) => {
      const signal = JSON.parse(event.data) as AgentSignal;
      setSignals((current) => [...current.slice(-79), signal]);
      signalSocket.send('ack');
    };
    signalSocket.onerror = () => setSignalSocketState('closed');
    signalSocket.onclose = () => setSignalSocketState('closed');

    const alertSocket = new WebSocket(`${wsBaseUrl}/ws/alerts`);
    alertSocket.onopen = () => {
      setAlertSocketState('open');
      alertSocket.send('subscribe');
    };
    alertSocket.onmessage = (event) => {
      const alert = JSON.parse(event.data) as PipelineAlert;
      setAlerts((current) => [alert, ...current].slice(0, 12));
      alertSocket.send('ack');
    };
    alertSocket.onerror = () => setAlertSocketState('closed');
    alertSocket.onclose = () => setAlertSocketState('closed');

    return () => {
      signalSocket.close();
      alertSocket.close();
    };
  }, []);

  async function hydrateDashboard(): Promise<void> {
    try {
      setError(null);
      const [healthResponse, splunkResponse, signalResponse, alertResponse] = await Promise.all([
        fetchJson<HealthResponse>('/health'),
        fetchJson<SplunkProbe>('/health/splunk'),
        fetchJson<AgentSignal[]>('/signals/recent'),
        fetchJson<PipelineAlert[]>('/alerts/recent'),
      ]);
      setHealth(healthResponse);
      setSplunkProbe(splunkResponse);
      setSignals(signalResponse);
      setAlerts(alertResponse);
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : 'Failed to load dashboard data.');
    }
  }

  async function triggerPipeline(): Promise<void> {
    try {
      setIsRunning(true);
      setError(null);
      const result = await fetchJson<RunResult>('/pipeline/run', { method: 'POST' });
      setRunResult(result);
      await hydrateDashboard();
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : 'Pipeline trigger failed.');
    } finally {
      setIsRunning(false);
    }
  }

  const latestAlert = alerts[0] ?? null;
  const latestSignals = useMemo(() => signals.slice(-12).reverse(), [signals]);
  const latestSid = latestAlert?.sid ?? splunkProbe?.sid;
  const activeRoute = useMemo(() => {
    const routeSignal = [...signals].reverse().find((signal) => signal.node === 'orchestrator_agent' && signal.stage === 'completed');
    return typeof routeSignal?.details.route_key === 'string' ? routeSignal.details.route_key : null;
  }, [signals]);

  const nodeStateMap = useMemo(() => {
    const stateMap: Record<string, NodeState> = Object.fromEntries(
      workflowNodes.map((node) => [node.key, 'idle' as NodeState]),
    );

    for (const signal of signals) {
      if (!(signal.node in stateMap)) {
        continue;
      }
      if (signal.stage === 'started') {
        stateMap[signal.node] = 'running';
      }
      if (signal.stage === 'completed') {
        stateMap[signal.node] = 'completed';
      }
    }

    return stateMap;
  }, [signals]);

  const latestSignalByNode = useMemo(() => {
    const entries = new Map<string, AgentSignal>();
    for (const signal of signals) {
      entries.set(signal.node, signal);
    }
    return entries;
  }, [signals]);
  const chosenAgentKey =
    activeRoute === 'network' ? 'network_agent' : activeRoute === 'storage' ? 'storage_agent' : activeRoute === 'compute' ? 'compute_agent' : null;

  return (
    <div className="app-shell">
      <div className="backdrop" />
      <header className="hero">
        <div>
          <p className="eyebrow">Cortex AIOps Control Surface</p>
          <h1>Live agent graph for Splunk-driven incident workflows.</h1>
          <p className="hero-copy">
            Watch the summary agent, LLM orchestrator, and specialist agents react to fresh telemetry in real time.
          </p>
        </div>
        <div className="hero-actions">
          <button className="primary-button" onClick={() => void triggerPipeline()} disabled={isRunning}>
            {isRunning ? 'Running pipeline...' : 'Trigger pipeline'}
          </button>
          <button className="ghost-button" onClick={() => void hydrateDashboard()}>
            Refresh state
          </button>
        </div>
      </header>

      {error ? <section className="error-banner">{error}</section> : null}

      <section className="status-grid">
        <article className="status-card">
          <span className="status-label">Backend</span>
          <strong>{health?.status ?? 'Loading'}</strong>
          <p>{health?.environment ? `Environment: ${health.environment}` : 'Waiting for health probe.'}</p>
        </article>
        <article className="status-card">
          <span className="status-label">Redis / Postgres</span>
          <strong>{health ? `${health.components.redis} / ${health.components.postgres}` : 'Loading'}</strong>
          <p>Stream fanout and operator feedback persistence.</p>
        </article>
        <article className="status-card">
          <span className="status-label">Signal stream</span>
          <strong>{signalSocketState}</strong>
          <p>{signals.length} runtime signals captured for the current dashboard session.</p>
        </article>
        <article className="status-card">
          <span className="status-label">Latest SID</span>
          <strong>{latestSid ?? 'Waiting'}</strong>
          <p>{splunkProbe ? `${splunkProbe.result_count} rows available from Splunk.` : 'Waiting for Splunk probe.'}</p>
        </article>
      </section>

      <main className="dashboard-grid">
        <section className="panel graph-panel">
          <div className="panel-header">
            <div>
              <p className="eyebrow">Workflow</p>
              <h2>Execution graph</h2>
            </div>
            <div className="socket-badges">
              <span className={`socket-badge socket-${signalSocketState}`}>Signals {signalSocketState}</span>
              <span className={`socket-badge socket-${alertSocketState}`}>Alerts {alertSocketState}</span>
            </div>
          </div>
          <div className="graph-lane">
            {workflowNodes.map((node) => {
              const nodeState = nodeStateMap[node.key];
              const signal = latestSignalByNode.get(node.key);
              const isRouteNode = node.key.endsWith('_agent') && node.key !== 'orchestrator_agent';
              const isChosenRoute = node.key === chosenAgentKey;

              return (
                <article
                  key={node.key}
                  className={`flow-node state-${nodeState} ${isChosenRoute ? 'route-selected' : ''} ${isRouteNode ? 'branch-node' : ''}`}
                >
                  <div className="node-topline">
                    <span className="node-name">{node.label}</span>
                    <span className={`state-pill state-${nodeState}`}>{nodeState}</span>
                  </div>
                  <p>{signal?.message ?? node.caption}</p>
                </article>
              );
            })}
          </div>
          <div className="graph-footer">
            <span>Latest route: {activeRoute ?? 'Waiting for orchestrator'}</span>
            <span>Last update: {formatTimestamp(latestSignals[0]?.created_at)}</span>
          </div>
        </section>

        <section className="panel timeline-panel">
          <div className="panel-header">
            <div>
              <p className="eyebrow">Signals</p>
              <h2>Agent timeline</h2>
            </div>
          </div>
          <div className="timeline-list">
            {latestSignals.length === 0 ? <p className="empty-state">No runtime signals yet.</p> : null}
            {latestSignals.map((signal) => (
              <article key={`${signal.created_at}-${signal.node}-${signal.stage}`} className="timeline-item">
                <div className="timeline-marker" />
                <div>
                  <div className="timeline-topline">
                    <strong>{signal.agent}</strong>
                    <span>{formatTimestamp(signal.created_at)}</span>
                  </div>
                  <p>{signal.message}</p>
                  <small>{signal.node} · {signal.stage} · service {signal.service}</small>
                </div>
              </article>
            ))}
          </div>
        </section>

        <section className="panel alert-panel">
          <div className="panel-header">
            <div>
              <p className="eyebrow">Decision</p>
              <h2>Latest alert and action</h2>
            </div>
          </div>
          {latestAlert ? (
            <div className="alert-body">
              <div className="alert-headline">
                <span className={`severity-chip severity-${latestAlert.alert.severity}`}>{latestAlert.alert.severity}</span>
                <h3>{latestAlert.alert.service}</h3>
              </div>
              <p>{latestAlert.insight.summary}</p>
              <div className="metric-grid">
                <div>
                  <span>Latency</span>
                  <strong>{latestAlert.alert.metrics.latency.toFixed(1)} ms</strong>
                </div>
                <div>
                  <span>Error rate</span>
                  <strong>{toPercent(latestAlert.alert.metrics.error_rate)}</strong>
                </div>
                <div>
                  <span>Traffic</span>
                  <strong>{latestAlert.alert.metrics.traffic}</strong>
                </div>
              </div>
              <div className="decision-card">
                <span className="status-label">Orchestrator output</span>
                <strong>{latestAlert.orchestrated_action.agent}</strong>
                <p>{latestAlert.orchestrated_action.action}</p>
                <small>{latestAlert.orchestrated_action.reason}</small>
              </div>
            </div>
          ) : (
            <p className="empty-state">Run the pipeline to create the first alert.</p>
          )}
        </section>

        <section className="panel splunk-panel">
          <div className="panel-header">
            <div>
              <p className="eyebrow">Source</p>
              <h2>Latest Splunk payload</h2>
            </div>
          </div>
          <div className="table-shell">
            <table>
              <thead>
                <tr>
                  <th>Service</th>
                  <th>Latency</th>
                  <th>Error rate</th>
                  <th>Traffic</th>
                  <th>Timestamp</th>
                </tr>
              </thead>
              <tbody>
                {splunkProbe?.results.map((row, index) => (
                  <tr key={`${row.service}-${index}`}>
                    <td>{row.service}</td>
                    <td>{row.latency}</td>
                    <td>{row.error_rate}</td>
                    <td>{row.traffic}</td>
                    <td>{row.timestamp}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section className="panel run-panel">
          <div className="panel-header">
            <div>
              <p className="eyebrow">Run summary</p>
              <h2>Latest trigger response</h2>
            </div>
          </div>
          {runResult ? (
            <div className="run-summary">
              <div>
                <span>Search name</span>
                <strong>{runResult.search_name}</strong>
              </div>
              <div>
                <span>Processed metrics</span>
                <strong>{runResult.processed_metrics}</strong>
              </div>
              <div>
                <span>Alert count</span>
                <strong>{runResult.alert_count}</strong>
              </div>
              <div>
                <span>SID</span>
                <strong>{runResult.sid}</strong>
              </div>
            </div>
          ) : (
            <p className="empty-state">Trigger the pipeline to capture the latest response.</p>
          )}
        </section>
      </main>
    </div>
  );
}