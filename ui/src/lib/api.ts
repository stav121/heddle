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
	const res = await fetch(path, { method: 'POST' });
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
