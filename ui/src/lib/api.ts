// Typed client for the Heddle HTTP API. Uses relative URLs so it works both
// against the embedded server (same origin) and the Vite dev proxy.

export interface Health {
	status: string;
	version: string;
}

export type WorkflowStatus = 'idle' | 'running' | 'paused' | 'failed';

export interface WorkflowSummary {
	id: string;
	name: string;
	schedule: string;
	status: WorkflowStatus;
	last_run: string | null;
	next_run: string | null;
	current_step: string | null;
	last_error: string | null;
}

export type RunState = 'queued' | 'running' | 'success' | 'failed' | 'cancelled' | 'interrupted';

export interface DagRun {
	id: string;
	workflow_id: string;
	logical_date: string;
	state: RunState;
	trigger: string;
	queued_at: string;
	started_at: string | null;
	finished_at: string | null;
	error: string | null;
}

async function getJson<T>(path: string): Promise<T> {
	const res = await fetch(path);
	if (!res.ok) {
		throw new Error(`${path} responded ${res.status}`);
	}
	return res.json() as Promise<T>;
}

export function getHealth(): Promise<Health> {
	return getJson<Health>('/api/health');
}

export function getWorkflows(): Promise<WorkflowSummary[]> {
	return getJson<WorkflowSummary[]>('/api/workflows');
}

async function postAction(path: string): Promise<void> {
	// The header marks the call as Heddle's own; the server refuses
	// state-changing requests without it (cross-site request protection).
	const res = await fetch(path, { method: 'POST', headers: { 'X-Heddle-Request': '1' } });
	if (!res.ok) {
		throw new Error(`${path} responded ${res.status}`);
	}
}

export function pauseWorkflow(id: string): Promise<void> {
	return postAction(`/api/workflows/${encodeURIComponent(id)}/pause`);
}

export function resumeWorkflow(id: string): Promise<void> {
	return postAction(`/api/workflows/${encodeURIComponent(id)}/resume`);
}

export function triggerWorkflow(id: string): Promise<void> {
	return postAction(`/api/workflows/${encodeURIComponent(id)}/trigger`);
}

export function getRuns(limit = 20): Promise<DagRun[]> {
	return getJson<DagRun[]>(`/api/runs?limit=${limit}`);
}

export function cancelRun(id: string): Promise<void> {
	return postAction(`/api/runs/${encodeURIComponent(id)}/cancel`);
}
