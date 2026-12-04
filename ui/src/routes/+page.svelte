<script lang="ts">
	import { onMount, onDestroy } from 'svelte';
	import {
		cancelRun,
		getHealth,
		getRuns,
		getWorkflows,
		pauseWorkflow,
		resumeWorkflow,
		triggerWorkflow,
		type DagRun,
		type Health,
		type RunState,
		type WorkflowStatus,
		type WorkflowSummary
	} from '$lib/api';

	let health = $state<Health | null>(null);
	let workflows = $state<WorkflowSummary[]>([]);
	let runs = $state<DagRun[]>([]);
	let error = $state<string | null>(null);
	let loading = $state(true);
	let lastUpdated = $state<Date | null>(null);

	const REFRESH_MS = 10_000;
	let timer: ReturnType<typeof setInterval> | undefined;

	async function load() {
		try {
			const [h, w, r] = await Promise.all([getHealth(), getWorkflows(), getRuns()]);
			health = h;
			workflows = w;
			runs = r;
			error = null;
			lastUpdated = new Date();
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		} finally {
			loading = false;
		}
	}

	onMount(() => {
		load();
		timer = setInterval(load, REFRESH_MS);
	});

	onDestroy(() => clearInterval(timer));

	// Ids with an action in flight, so their buttons disable without blocking the row.
	let busy = $state<Set<string>>(new Set());

	async function act(action: (id: string) => Promise<void>, id: string) {
		busy = new Set(busy).add(id);
		try {
			await action(id);
			await load();
		} catch (e) {
			error = e instanceof Error ? e.message : String(e);
		} finally {
			const next = new Set(busy);
			next.delete(id);
			busy = next;
		}
	}

	// Tailwind classes per status pill.
	const statusPill: Record<WorkflowStatus, string> = {
		idle: 'bg-slate-700/60 text-slate-200 ring-slate-500/40',
		running: 'bg-sky-500/15 text-sky-300 ring-sky-500/40',
		paused: 'bg-amber-500/15 text-amber-300 ring-amber-500/40',
		failed: 'bg-rose-500/15 text-rose-300 ring-rose-500/40'
	};

	const runPill: Record<RunState, string> = {
		queued: 'bg-slate-700/60 text-slate-200 ring-slate-500/40',
		running: 'bg-sky-500/15 text-sky-300 ring-sky-500/40',
		success: 'bg-emerald-500/15 text-emerald-300 ring-emerald-500/40',
		failed: 'bg-rose-500/15 text-rose-300 ring-rose-500/40',
		cancelled: 'bg-amber-500/15 text-amber-300 ring-amber-500/40',
		interrupted: 'bg-amber-500/15 text-amber-300 ring-amber-500/40'
	};

	// How long a run took, or has been going.
	function took(run: DagRun): string {
		if (!run.started_at) return '-';
		const end = run.finished_at ? new Date(run.finished_at) : new Date();
		const secs = (end.getTime() - new Date(run.started_at).getTime()) / 1000;
		return secs < 60 ? `${secs.toFixed(1)}s` : `${Math.floor(secs / 60)}m ${Math.round(secs % 60)}s`;
	}

	function fmt(ts: string | null): string {
		if (!ts) return '-';
		const d = new Date(ts);
		return Number.isNaN(d.getTime()) ? ts : d.toLocaleString();
	}
</script>

<div class="min-h-full bg-slate-950 text-slate-100">
	<header class="border-b border-slate-800/80">
		<div class="mx-auto flex max-w-5xl items-center gap-3 px-6 py-4">
			<img src="/logo-alt.svg" alt="" width="36" height="36" />
			<div class="flex-1">
				<h1 class="text-lg font-semibold leading-tight">Heddle</h1>
				<p class="text-xs text-slate-400">Workflow orchestrator</p>
			</div>

			{#if health}
				<span
					class="inline-flex items-center gap-2 rounded-full bg-emerald-500/15 px-3 py-1 text-xs font-medium text-emerald-300 ring-1 ring-emerald-500/40"
				>
					<span class="size-1.5 rounded-full bg-emerald-400"></span>
					healthy - v{health.version}
				</span>
			{:else if error}
				<span
					class="inline-flex items-center gap-2 rounded-full bg-rose-500/15 px-3 py-1 text-xs font-medium text-rose-300 ring-1 ring-rose-500/40"
				>
					<span class="size-1.5 rounded-full bg-rose-400"></span>
					unreachable
				</span>
			{/if}
		</div>
	</header>

	<main class="mx-auto max-w-5xl px-6 py-8">
		<div class="mb-4 flex items-end justify-between">
			<div>
				<h2 class="text-base font-semibold">Workflows</h2>
				<p class="text-xs text-slate-400">
					{#if lastUpdated}
						Updated {lastUpdated.toLocaleTimeString()}
					{:else}
						Loading...
					{/if}
				</p>
			</div>
			<button
				class="rounded-md border border-slate-700 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-800 disabled:opacity-50"
				onclick={load}
				disabled={loading}
			>
				Refresh
			</button>
		</div>

		{#if error && workflows.length === 0}
			<div class="rounded-lg border border-rose-500/30 bg-rose-500/10 p-4 text-sm text-rose-200">
				Could not reach the API: {error}
			</div>
		{:else if loading && workflows.length === 0}
			<div class="rounded-lg border border-slate-800 bg-slate-900/50 p-8 text-center text-sm text-slate-400">
				Loading workflows...
			</div>
		{:else if workflows.length === 0}
			<div class="rounded-lg border border-slate-800 bg-slate-900/50 p-8 text-center text-sm text-slate-400">
				No workflows yet.
			</div>
		{:else}
			<div class="overflow-hidden rounded-lg border border-slate-800">
				<table class="w-full text-left text-sm">
					<thead class="bg-slate-900/70 text-xs uppercase tracking-wide text-slate-400">
						<tr>
							<th class="px-4 py-3 font-medium">Name</th>
							<th class="px-4 py-3 font-medium">Status</th>
							<th class="px-4 py-3 font-medium">Schedule</th>
							<th class="px-4 py-3 font-medium">Last run</th>
							<th class="px-4 py-3 font-medium">Next run</th>
							<th class="px-4 py-3 text-right font-medium">Actions</th>
						</tr>
					</thead>
					<tbody class="divide-y divide-slate-800">
						{#each workflows as wf (wf.id)}
							<tr class="bg-slate-900/30 hover:bg-slate-900/60">
								<td class="px-4 py-3 font-medium text-slate-100">{wf.name}</td>
								<td class="px-4 py-3">
									<span
										class="inline-flex rounded-full px-2.5 py-0.5 text-xs font-medium capitalize ring-1 {statusPill[
											wf.status
										]}"
									>
										{wf.status}
									</span>
								</td>
								<td class="px-4 py-3">
									<code class="rounded bg-slate-800 px-1.5 py-0.5 text-xs text-slate-300">
										{wf.schedule}
									</code>
								</td>
								<td class="px-4 py-3 text-slate-300">{fmt(wf.last_run)}</td>
								<td class="px-4 py-3 text-slate-300">{fmt(wf.next_run)}</td>
								<td class="px-4 py-3">
									<div class="flex justify-end gap-2">
										{#if wf.status === 'paused'}
											<button
												class="rounded-md border border-slate-700 px-2.5 py-1 text-xs font-medium text-emerald-300 hover:bg-slate-800 disabled:opacity-50"
												onclick={() => act(resumeWorkflow, wf.id)}
												disabled={busy.has(wf.id)}
											>
												Resume
											</button>
										{:else}
											<button
												class="rounded-md border border-slate-700 px-2.5 py-1 text-xs font-medium text-amber-300 hover:bg-slate-800 disabled:opacity-50"
												onclick={() => act(pauseWorkflow, wf.id)}
												disabled={busy.has(wf.id)}
											>
												Pause
											</button>
										{/if}
										<button
											class="rounded-md border border-slate-700 px-2.5 py-1 text-xs font-medium text-sky-300 hover:bg-slate-800 disabled:opacity-50"
											onclick={() => act(triggerWorkflow, wf.id)}
											disabled={busy.has(wf.id)}
										>
											Run
										</button>
									</div>
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		{/if}

		<div class="mb-4 mt-10">
			<h2 class="text-base font-semibold">Recent runs</h2>
		</div>
		{#if runs.length === 0}
			<div class="rounded-lg border border-slate-800 bg-slate-900/50 p-8 text-center text-sm text-slate-400">
				No runs yet.
			</div>
		{:else}
			<div class="overflow-hidden rounded-lg border border-slate-800">
				<table class="w-full text-left text-sm">
					<thead class="bg-slate-900/70 text-xs uppercase tracking-wide text-slate-400">
						<tr>
							<th class="px-4 py-3 font-medium">Workflow</th>
							<th class="px-4 py-3 font-medium">State</th>
							<th class="px-4 py-3 font-medium">Trigger</th>
							<th class="px-4 py-3 font-medium">Started</th>
							<th class="px-4 py-3 font-medium">Took</th>
							<th class="px-4 py-3 text-right font-medium">Actions</th>
						</tr>
					</thead>
					<tbody class="divide-y divide-slate-800">
						{#each runs as run (run.id)}
							<tr class="bg-slate-900/30 hover:bg-slate-900/60" title={run.error ?? run.id}>
								<td class="px-4 py-3 font-medium text-slate-100">{run.workflow_id}</td>
								<td class="px-4 py-3">
									<span
										class="inline-flex rounded-full px-2.5 py-0.5 text-xs font-medium capitalize ring-1 {runPill[
											run.state
										]}"
									>
										{run.state}
									</span>
								</td>
								<td class="px-4 py-3 text-slate-300">{run.trigger}</td>
								<td class="px-4 py-3 text-slate-300">{fmt(run.started_at)}</td>
								<td class="px-4 py-3 text-slate-300">{took(run)}</td>
								<td class="px-4 py-3">
									<div class="flex justify-end">
										{#if run.state === 'running' || run.state === 'queued'}
											<button
												class="rounded-md border border-slate-700 px-2.5 py-1 text-xs font-medium text-rose-300 hover:bg-slate-800 disabled:opacity-50"
												onclick={() => act(cancelRun, run.id)}
												disabled={busy.has(run.id)}
											>
												Cancel
											</button>
										{/if}
									</div>
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		{/if}
	</main>
</div>
