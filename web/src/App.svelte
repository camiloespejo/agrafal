<script lang="ts">
    import { onMount } from "svelte";
    import {
        ApiError,
        cancelRun,
        defaultPayloadForWorkflow,
        getHealth,
        getRun,
        getWorkflowGraph,
        getWorkflowMermaid,
        hasApiKey,
        listRuns,
        listWorkflows,
        resumeRun,
        runFromNode,
        submitRun,
        subscribeRunEvents,
    } from "./lib/api";
    import ApiKeyDialog from "./lib/components/ApiKeyDialog.svelte";
    import BigPictureView from "./lib/components/BigPictureView.svelte";
    import DagCanvas from "./lib/components/DagCanvas.svelte";
    import InspectorPanel from "./lib/components/InspectorPanel.svelte";
    import OpsDrawer from "./lib/components/OpsDrawer.svelte";
    import RunModal from "./lib/components/RunModal.svelte";
    import {
        nodeStatusToVisual,
        type ExecutionEvent,
        type HealthResponse,
        type InspectorTab,
        type LayoutDirection,
        type OpsDrawerTab,
        type RunRecord,
        type ThemeMode,
        type TimestampedEvent,
        type VisualNodeState,
        type WorkflowGraphInfo,
    } from "./lib/types";

    type AppView = "workspace" | "big-picture";
    type RunStatusFilter = "All" | "Running" | "Failed" | "Succeeded";
    const RUN_STATUS_FILTERS: RunStatusFilter[] = [
        "All",
        "Running",
        "Failed",
        "Succeeded",
    ];
    const TERMINAL_RUN_STATUSES = new Set([
        "Succeeded",
        "Failed",
        "Cancelled",
        "TimedOut",
    ]);
    const TERMINAL_NODE_KINDS = new Set([
        "succeeded",
        "failed",
        "skipped",
        "cancelled",
    ]);
    const UNAUTHORIZED_REASON =
        "Server requires an API key (401 Unauthorized).";

    let theme = $state<ThemeMode>("light");
    let activeView = $state<AppView>("workspace");
    let bigPictureRefreshTick = $state(0);
    let direction = $state<LayoutDirection>("LR");
    let fitSignal = $state(0);

    let health = $state<HealthResponse | null>(null);
    let healthOnline = $state(false);

    let workflows = $state<string[]>([]);
    let selectedWorkflow = $state<string | null>(null);
    let graph = $state<WorkflowGraphInfo | null>(null);
    let selectedNodeId = $state<string | null>(null);

    let runs = $state<RunRecord[]>([]);
    let runStatusFilter = $state<RunStatusFilter>("All");
    let activeRun = $state<RunRecord | null>(null);
    let liveNodeStates = $state<Record<string, VisualNodeState>>({});
    let liveContext = $state<Record<string, unknown>>({});
    let events = $state<TimestampedEvent[]>([]);
    let eventSeq = 0;

    let nowMs = $state(Date.now());

    let modalMode = $state<"trigger" | "resume" | null>(null);
    let triggerPayloadOverride = $state<Record<string, unknown> | null>(null);
    let modalBusy = $state(false);
    let isRunningSubgraph = $state(false);
    let bannerMessage = $state<string | null>(null);

    let opsDrawerOpen = $state(false);
    let opsDrawerTab = $state<OpsDrawerTab>("schedules");

    let apiKeyDialogOpen = $state(false);
    let apiKeyReason = $state<string | null>(null);
    let apiKeyConfigured = $state(hasApiKey());
    let authPromptDismissed = $state(false);

    let inspectorTab = $state<InspectorTab>("node");
    let sidebarCollapsed = $state(false);
    let inspectorCollapsed = $state(false);
    let sidebarWidth = $state(256);
    let inspectorWidth = $state(320);
    let resizingPane = $state<"sidebar" | "inspector" | null>(null);

    let shortcutsOpen = $state(false);
    let urlSyncReady = $state(false);

    let unsubscribeSse: (() => void) | null = null;
    let stopActiveResize: (() => void) | null = null;

    const selectedNode = $derived(
        graph?.nodes.find((n) => n.id === selectedNodeId) ?? null,
    );

    const selectedNodeState = $derived<VisualNodeState>(
        selectedNodeId
            ? (liveNodeStates[selectedNodeId] ?? { kind: "idle" })
            : { kind: "idle" },
    );

    const isActiveRunTerminal = $derived(
        activeRun ? TERMINAL_RUN_STATUSES.has(activeRun.status) : true,
    );

    const canResumeActiveRun = $derived(
        activeRun !== null &&
            ["Failed", "Cancelled", "TimedOut"].includes(activeRun.status),
    );

    const runTotalTasks = $derived.by(() => {
        if (graph && graph.nodes.length > 0) return graph.nodes.length;
        return Object.keys(liveNodeStates).length;
    });

    const runCompletedTasks = $derived.by(() => {
        let count = 0;
        for (const st of Object.values(liveNodeStates)) {
            if (TERMINAL_NODE_KINDS.has(st.kind)) {
                count += 1;
            }
        }
        return runTotalTasks > 0 ? Math.min(count, runTotalTasks) : count;
    });

    const runRunningTasks = $derived.by(() => {
        let count = 0;
        for (const st of Object.values(liveNodeStates)) {
            if (st.kind === "running" || st.kind === "retrying") {
                count += 1;
            }
        }
        return count;
    });

    const runProgressPercent = $derived.by(() => {
        if (!activeRun) return 0;
        if (runTotalTasks === 0) return isActiveRunTerminal ? 100 : 0;
        return Math.min(
            100,
            Math.round((runCompletedTasks / runTotalTasks) * 100),
        );
    });

    const activeRunElapsedLabel = $derived.by(() => {
        if (!activeRun) return "";
        if (!isActiveRunTerminal) {
            return formatLiveElapsed(
                Math.max(0, nowMs - activeRun.created_at_ms),
            );
        }
        return formatDurationMs(activeRun.total_duration_ms);
    });

    const modalInitialJson = $derived.by(() => {
        if (modalMode === "resume") {
            return JSON.stringify({}, null, 2);
        }
        if (triggerPayloadOverride !== null) {
            return JSON.stringify(triggerPayloadOverride, null, 2);
        }
        const preset =
            graph?.default_input && Object.keys(graph.default_input).length > 0
                ? graph.default_input
                : defaultPayloadForWorkflow(selectedWorkflow ?? "");
        return JSON.stringify(preset, null, 2);
    });

    $effect(() => {
        if (!urlSyncReady) return;
        syncUrlParams(activeView, selectedWorkflow, activeRun?.run_id ?? null);
    });

    function syncUrlParams(
        view: AppView,
        workflow: string | null,
        runId: string | null,
    ) {
        try {
            const url = new URL(window.location.href);
            if (view === "big-picture") {
                url.searchParams.set("view", "big-picture");
            } else {
                url.searchParams.delete("view");
            }
            if (workflow) {
                url.searchParams.set("workflow", workflow);
            } else {
                url.searchParams.delete("workflow");
            }
            if (runId) {
                url.searchParams.set("run", runId);
            } else {
                url.searchParams.delete("run");
            }
            const nextSearch = url.search;
            if (nextSearch !== window.location.search) {
                window.history.replaceState(
                    window.history.state,
                    "",
                    `${url.pathname}${nextSearch}${url.hash}`,
                );
            }
        } catch {
            // ignore history errors in restricted contexts
        }
    }

    function applyTheme(next: ThemeMode) {
        theme = next;
        document.documentElement.setAttribute("data-theme", next);
        try {
            localStorage.setItem("agrafal-theme", next);
        } catch {
            // ignore storage failure
        }
    }

    function toggleTheme() {
        applyTheme(theme === "light" ? "dark" : "light");
    }

    function notify(msg: string) {
        bannerMessage = msg;
        window.setTimeout(() => {
            if (bannerMessage === msg) bannerMessage = null;
        }, 3600);
    }

    function openAuthDialog(reason: string | null = null) {
        opsDrawerOpen = false;
        shortcutsOpen = false;
        apiKeyReason = reason;
        apiKeyDialogOpen = true;
    }

    function handleAuthRequired() {
        openAuthDialog(UNAUTHORIZED_REASON);
    }

    function handleApiError(
        err: unknown,
        options?: { fallbackMessage?: string; silentPoll?: boolean },
    ): boolean {
        if (err instanceof ApiError && err.status === 401) {
            if (!options?.silentPoll || !authPromptDismissed) {
                openAuthDialog(UNAUTHORIZED_REASON);
            }
            return true;
        }
        if (options?.fallbackMessage) {
            notify(
                err instanceof Error ? err.message : options.fallbackMessage,
            );
        }
        return false;
    }

    function openOps(tab: OpsDrawerTab) {
        shortcutsOpen = false;
        opsDrawerTab = tab;
        opsDrawerOpen = true;
    }

    function openTriggerModal() {
        if (!selectedWorkflow) return;
        shortcutsOpen = false;
        triggerPayloadOverride = null;
        modalMode = "trigger";
    }

    function openRerunModal() {
        if (!selectedWorkflow || !activeRun) return;
        shortcutsOpen = false;
        triggerPayloadOverride = activeRun.input_context ?? {};
        modalMode = "trigger";
    }

    function openResumeModal() {
        if (!selectedWorkflow || !activeRun) return;
        shortcutsOpen = false;
        triggerPayloadOverride = null;
        modalMode = "resume";
    }

    function closeModal() {
        modalMode = null;
        triggerPayloadOverride = null;
    }

    function stopSse() {
        if (unsubscribeSse) {
            unsubscribeSse();
            unsubscribeSse = null;
        }
    }

    function hydrateStatesFromRun(record: RunRecord) {
        const next: Record<string, VisualNodeState> = {};
        for (const [nodeId, st] of Object.entries(record.node_results)) {
            next[nodeId] = nodeStatusToVisual(st);
        }
        liveNodeStates = next;
        liveContext = record.context_snapshot ?? {};
    }

    function mergeStatesFromRun(record: RunRecord) {
        const next: Record<string, VisualNodeState> = { ...liveNodeStates };
        for (const [nodeId, st] of Object.entries(record.node_results)) {
            next[nodeId] = nodeStatusToVisual(st);
        }
        liveNodeStates = next;
        if (
            record.context_snapshot &&
            Object.keys(record.context_snapshot).length > 0
        ) {
            liveContext = record.context_snapshot;
        }
    }

    function applyExecutionEvent(event: ExecutionEvent) {
        eventSeq += 1;
        events = [
            { id: eventSeq, receivedAtMs: Date.now(), event },
            ...events,
        ].slice(0, 120);

        switch (event.type) {
            case "node_started":
                liveNodeStates = {
                    ...liveNodeStates,
                    [event.node_id]: {
                        kind: "running",
                        attempts: event.attempt,
                    },
                };
                break;
            case "node_retry_scheduled":
                liveNodeStates = {
                    ...liveNodeStates,
                    [event.node_id]: {
                        kind: "retrying",
                        attempts: event.attempt,
                        backoff_ms: event.backoff_ms,
                        error: event.error,
                    },
                };
                break;
            case "node_completed":
                liveNodeStates = {
                    ...liveNodeStates,
                    [event.node_id]: nodeStatusToVisual(event.status),
                };
                break;
            case "workflow_completed":
                if (activeRun) {
                    void refreshSingleRun(activeRun.run_id);
                }
                void refreshRuns();
                void refreshHealth();
                break;
            case "workflow_started":
            case "node_log":
                break;
        }
    }

    async function refreshHealth(silentPoll = false) {
        try {
            health = await getHealth();
            healthOnline = true;
        } catch (err) {
            healthOnline = false;
            handleApiError(err, { silentPoll });
        }
    }

    async function refreshRuns(silentPoll = false) {
        const wf = selectedWorkflow;
        const filter = runStatusFilter;
        if (!wf) {
            runs = [];
            return;
        }
        try {
            const fetched = await listRuns({
                workflow: wf,
                status: filter === "All" ? undefined : filter,
                limit: 25,
            });
            if (selectedWorkflow === wf && runStatusFilter === filter) {
                runs = fetched;
            }
        } catch (err) {
            handleApiError(err, { silentPoll });
        }
    }

    async function refreshSingleRun(runId: string) {
        try {
            const updated = await getRun(runId);
            if (activeRun?.run_id === runId) {
                activeRun = updated;
                if (TERMINAL_RUN_STATUSES.has(updated.status)) {
                    hydrateStatesFromRun(updated);
                } else {
                    mergeStatesFromRun(updated);
                }
            }
            runs = runs.map((r) => (r.run_id === runId ? updated : r));
        } catch (err) {
            handleApiError(err, { silentPoll: true });
        }
    }

    async function selectWorkflow(name: string) {
        stopSse();
        selectedWorkflow = name;
        activeRun = null;
        liveNodeStates = {};
        liveContext = {};
        events = [];

        try {
            const loaded = await getWorkflowGraph(name);
            if (selectedWorkflow !== name) return;
            graph = loaded;
            selectedNodeId = loaded.nodes[0]?.id ?? null;
            await refreshRuns();
        } catch (err) {
            handleApiError(err, {
                fallbackMessage: "Failed to load workflow graph",
            });
        }
    }

    async function selectRun(record: RunRecord) {
        stopSse();
        activeRun = record;
        events = [];
        hydrateStatesFromRun(record);

        const terminal = TERMINAL_RUN_STATUSES.has(record.status);
        if (!terminal) {
            unsubscribeSse = subscribeRunEvents(
                record.run_id,
                (env) => applyExecutionEvent(env.event),
                () => {
                    void refreshSingleRun(record.run_id);
                    void refreshRuns();
                },
            );
        }
        await refreshSingleRun(record.run_id);
    }

    function setRunStatusFilter(filter: RunStatusFilter) {
        if (runStatusFilter === filter) return;
        runStatusFilter = filter;
        void refreshRuns();
    }

    async function loadInitialFromUrl() {
        const params = new URLSearchParams(window.location.search);
        if (params.get("view") === "big-picture") {
            activeView = "big-picture";
        }
        const requestedWorkflow = params.get("workflow");
        const requestedRunId = params.get("run");

        await refreshHealth();
        try {
            const loadedWorkflows = await listWorkflows();
            workflows = loadedWorkflows;

            let initialRun: RunRecord | null = null;
            if (requestedRunId) {
                try {
                    initialRun = await getRun(requestedRunId);
                } catch (err) {
                    if (!handleApiError(err)) {
                        notify(`Run ${requestedRunId} not found`);
                    }
                }
            }

            const targetWorkflow =
                initialRun && loadedWorkflows.includes(initialRun.workflow_name)
                    ? initialRun.workflow_name
                    : requestedWorkflow &&
                        loadedWorkflows.includes(requestedWorkflow)
                      ? requestedWorkflow
                      : (loadedWorkflows[0] ?? null);

            if (targetWorkflow) {
                await selectWorkflow(targetWorkflow);
                if (initialRun) {
                    await selectRun(initialRun);
                }
            }
        } catch (err) {
            if (!handleApiError(err)) {
                notify("Unable to reach agrafal-server on 127.0.0.1:8081");
            }
        } finally {
            urlSyncReady = true;
        }
    }

    async function handlePopState() {
        const params = new URLSearchParams(window.location.search);
        activeView =
            params.get("view") === "big-picture" ? "big-picture" : "workspace";
        const requestedWorkflow = params.get("workflow");
        const requestedRunId = params.get("run");

        if (
            requestedWorkflow &&
            workflows.includes(requestedWorkflow) &&
            requestedWorkflow !== selectedWorkflow
        ) {
            await selectWorkflow(requestedWorkflow);
        }

        if (requestedRunId) {
            if (activeRun?.run_id !== requestedRunId) {
                try {
                    const rec = await getRun(requestedRunId);
                    if (
                        rec.workflow_name !== selectedWorkflow &&
                        workflows.includes(rec.workflow_name)
                    ) {
                        await selectWorkflow(rec.workflow_name);
                    }
                    await selectRun(rec);
                } catch (err) {
                    handleApiError(err, {
                        fallbackMessage: `Run ${requestedRunId} not found`,
                    });
                }
            }
        } else if (activeRun !== null) {
            stopSse();
            activeRun = null;
            liveNodeStates = {};
            liveContext = {};
            events = [];
        }
    }

    async function handleApiKeySaved(hasKey: boolean) {
        apiKeyConfigured = hasKey;
        apiKeyDialogOpen = false;
        apiKeyReason = null;
        authPromptDismissed = false;
        bigPictureRefreshTick += 1;
        notify(hasKey ? "API key saved" : "API key cleared");

        if (!selectedWorkflow) {
            urlSyncReady = false;
            await loadInitialFromUrl();
            return;
        }

        await refreshHealth();
        try {
            const loadedWorkflows = await listWorkflows();
            workflows = loadedWorkflows;
            if (loadedWorkflows.includes(selectedWorkflow)) {
                const loadedGraph = await getWorkflowGraph(selectedWorkflow);
                graph = loadedGraph;
                if (
                    !selectedNodeId ||
                    !loadedGraph.nodes.some((n) => n.id === selectedNodeId)
                ) {
                    selectedNodeId = loadedGraph.nodes[0]?.id ?? null;
                }
                await refreshRuns();
                if (activeRun) {
                    await refreshSingleRun(activeRun.run_id);
                }
            } else if (loadedWorkflows.length > 0) {
                await selectWorkflow(loadedWorkflows[0]);
            }
        } catch (err) {
            handleApiError(err, {
                fallbackMessage: "Failed to refresh workspace after saving key",
            });
        }
    }

    async function handleModalSubmit(
        payload: Record<string, unknown>,
        idempotencyKey?: string,
    ) {
        if (!selectedWorkflow) return;
        modalBusy = true;

        try {
            if (modalMode === "trigger") {
                const accepted = await submitRun(
                    selectedWorkflow,
                    payload,
                    idempotencyKey,
                );
                closeModal();
                stopSse();
                events = [];
                liveNodeStates = {};
                liveContext = payload;

                const startedAt = Date.now();
                activeRun = {
                    run_id: accepted.run_id,
                    workflow_name: accepted.workflow_name,
                    workflow_id: accepted.workflow_id,
                    status: accepted.status,
                    idempotency_key: idempotencyKey?.trim() || null,
                    input_context: payload,
                    context_snapshot: payload,
                    node_results: {},
                    total_duration_ms: 0,
                    error_message: null,
                    created_at_ms: startedAt,
                    updated_at_ms: startedAt,
                    finished_at_ms: null,
                };

                unsubscribeSse = subscribeRunEvents(
                    accepted.run_id,
                    (env) => applyExecutionEvent(env.event),
                    () => {
                        void refreshSingleRun(accepted.run_id);
                        void refreshRuns();
                        void refreshHealth();
                    },
                );

                const record = await getRun(accepted.run_id);
                if (activeRun?.run_id === accepted.run_id) {
                    if (
                        !TERMINAL_RUN_STATUSES.has(activeRun.status) ||
                        TERMINAL_RUN_STATUSES.has(record.status)
                    ) {
                        activeRun = record;
                        if (TERMINAL_RUN_STATUSES.has(record.status)) {
                            hydrateStatesFromRun(record);
                        } else {
                            mergeStatesFromRun(record);
                        }
                    }
                }
                await Promise.all([refreshRuns(), refreshHealth()]);

                notify(
                    accepted.idempotent_replay
                        ? `Replayed idempotent run ${accepted.run_id}`
                        : `Started run ${accepted.run_id}`,
                );
            } else if (modalMode === "resume" && activeRun) {
                const targetId = activeRun.run_id;
                await resumeRun(targetId, payload);
                closeModal();
                stopSse();
                events = [];

                unsubscribeSse = subscribeRunEvents(
                    targetId,
                    (env) => applyExecutionEvent(env.event),
                    () => {
                        void refreshSingleRun(targetId);
                        void refreshRuns();
                        void refreshHealth();
                    },
                );
                await refreshSingleRun(targetId);
                await refreshRuns();
                notify(`Resumed run ${targetId}`);
            }
        } catch (err) {
            handleApiError(err, { fallbackMessage: "Operation failed" });
        } finally {
            modalBusy = false;
        }
    }

    async function handleCancelRun() {
        if (!activeRun) return;
        const targetId = activeRun.run_id;
        try {
            await cancelRun(targetId);
            await refreshSingleRun(targetId);
            await refreshRuns();
            notify(`Cancellation requested for ${targetId}`);
        } catch (err) {
            handleApiError(err, { fallbackMessage: "Failed to cancel run" });
        }
    }

    async function handleRunFromNode(nodeId: string) {
        if (!selectedWorkflow) return;
        isRunningSubgraph = true;
        try {
            const baseContext =
                Object.keys(liveContext).length > 0
                    ? liveContext
                    : (graph?.default_input ??
                      defaultPayloadForWorkflow(selectedWorkflow));
            const res = await runFromNode(
                selectedWorkflow,
                nodeId,
                baseContext,
            );
            const next: Record<string, VisualNodeState> = {};
            for (const [id, st] of Object.entries(res.report.node_results)) {
                next[id] = nodeStatusToVisual(st);
            }
            liveNodeStates = next;
            liveContext = res.output;
            notify(
                `Subgraph from '${nodeId}' completed in ${res.total_duration_ms}ms`,
            );
        } catch (err) {
            handleApiError(err, {
                fallbackMessage: "Subgraph execution failed",
            });
        } finally {
            isRunningSubgraph = false;
        }
    }

    async function handleCopyMermaid(): Promise<void> {
        if (!selectedWorkflow) return;
        try {
            const mermaid = await getWorkflowMermaid(selectedWorkflow);
            await navigator.clipboard.writeText(mermaid);
            notify("Copied Mermaid diagram");
        } catch (err) {
            handleApiError(err, {
                fallbackMessage: "Failed to copy Mermaid diagram",
            });
        }
    }

    function startResize(pane: "sidebar" | "inspector", e: PointerEvent) {
        e.preventDefault();
        stopActiveResize?.();

        resizingPane = pane;
        const startX = e.clientX;
        const startWidth = pane === "sidebar" ? sidebarWidth : inspectorWidth;
        const prevCursor = document.body.style.cursor;
        const prevUserSelect = document.body.style.userSelect;
        document.body.style.cursor = "col-resize";
        document.body.style.userSelect = "none";

        const onPointerMove = (ev: PointerEvent) => {
            const dx = ev.clientX - startX;
            if (pane === "sidebar") {
                sidebarWidth = Math.min(
                    380,
                    Math.max(200, Math.round(startWidth + dx)),
                );
            } else {
                inspectorWidth = Math.min(
                    520,
                    Math.max(260, Math.round(startWidth - dx)),
                );
            }
        };

        const cleanup = () => {
            window.removeEventListener("pointermove", onPointerMove);
            window.removeEventListener("pointerup", cleanup);
            window.removeEventListener("pointercancel", cleanup);
            document.body.style.cursor = prevCursor;
            document.body.style.userSelect = prevUserSelect;
            resizingPane = null;
            stopActiveResize = null;
        };

        stopActiveResize = cleanup;
        window.addEventListener("pointermove", onPointerMove);
        window.addEventListener("pointerup", cleanup);
        window.addEventListener("pointercancel", cleanup);
    }

    async function handleOpenFromBigPicture(workflow: string, runId?: string) {
        activeView = "workspace";
        if (selectedWorkflow !== workflow) {
            await selectWorkflow(workflow);
        }
        if (runId) {
            const existing = runs.find((r) => r.run_id === runId);
            if (existing) {
                await selectRun(existing);
            } else {
                try {
                    const rec = await getRun(runId);
                    await selectRun(rec);
                } catch (err) {
                    handleApiError(err, {
                        fallbackMessage: `Failed to load run ${runId}`,
                    });
                }
            }
        }
    }

    async function handleTriggerFromBigPicture(workflow: string) {
        if (selectedWorkflow !== workflow) {
            await selectWorkflow(workflow);
        }
        openTriggerModal();
    }

    function isEditableTarget(target: EventTarget | null): boolean {
        if (!(target instanceof HTMLElement)) return false;
        const tag = target.tagName;
        if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") {
            return true;
        }
        if (target.isContentEditable) return true;
        return Boolean(target.closest('[contenteditable="true"]'));
    }

    function handleGlobalKeydown(e: KeyboardEvent) {
        if (modalMode !== null || opsDrawerOpen || apiKeyDialogOpen) {
            return;
        }

        if (e.key === "Escape") {
            if (shortcutsOpen) {
                shortcutsOpen = false;
                return;
            }
            if (!isEditableTarget(e.target) && selectedNodeId !== null) {
                selectedNodeId = null;
            }
            return;
        }

        if (e.metaKey || e.ctrlKey || e.altKey) return;
        if (isEditableTarget(e.target)) return;

        switch (e.key) {
            case "b":
            case "B":
                e.preventDefault();
                activeView =
                    activeView === "big-picture" ? "workspace" : "big-picture";
                break;
            case "f":
            case "F":
                if (activeView === "workspace") {
                    e.preventDefault();
                    fitSignal += 1;
                }
                break;
            case "r":
            case "R":
                if (selectedWorkflow) {
                    e.preventDefault();
                    openTriggerModal();
                }
                break;
            case "[":
                if (activeView === "workspace") {
                    e.preventDefault();
                    sidebarCollapsed = !sidebarCollapsed;
                }
                break;
            case "]":
                if (activeView === "workspace") {
                    e.preventDefault();
                    inspectorCollapsed = !inspectorCollapsed;
                }
                break;
            case "1":
                if (activeView === "workspace") {
                    e.preventDefault();
                    inspectorCollapsed = false;
                    inspectorTab = "node";
                }
                break;
            case "2":
                if (activeView === "workspace") {
                    e.preventDefault();
                    inspectorCollapsed = false;
                    inspectorTab = "context";
                }
                break;
            case "3":
                if (activeView === "workspace") {
                    e.preventDefault();
                    inspectorCollapsed = false;
                    inspectorTab = "events";
                }
                break;
            case "4":
                if (activeView === "workspace") {
                    e.preventDefault();
                    inspectorCollapsed = false;
                    inspectorTab = "timeline";
                }
                break;
            case "?":
                e.preventDefault();
                shortcutsOpen = !shortcutsOpen;
                break;
        }
    }

    function handleGlobalPointerDown(e: PointerEvent) {
        if (!shortcutsOpen) return;
        const target = e.target;
        if (target instanceof Element && target.closest(".shortcuts-anchor")) {
            return;
        }
        shortcutsOpen = false;
    }

    function formatRelativeTime(ms: number, now: number): string {
        const diffSec = Math.max(0, Math.floor((now - ms) / 1000));
        if (diffSec < 60) return `${diffSec}s ago`;
        if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
        if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
        return `${Math.floor(diffSec / 86400)}d ago`;
    }

    function formatLiveElapsed(ms: number): string {
        const safe = Math.max(0, ms);
        if (safe < 60_000) {
            return `${(safe / 1000).toFixed(1)}s`;
        }
        const mins = Math.floor(safe / 60_000);
        const secs = ((safe % 60_000) / 1000).toFixed(1);
        return `${mins}m ${secs}s`;
    }

    function formatDurationMs(ms: number): string {
        const safe = Math.max(0, ms);
        if (safe < 1000) return `${Math.round(safe)}ms`;
        if (safe < 60_000) return `${(safe / 1000).toFixed(1)}s`;
        const mins = Math.floor(safe / 60_000);
        const secs = ((safe % 60_000) / 1000).toFixed(1);
        return `${mins}m ${secs}s`;
    }

    function runItemDurationLabel(run: RunRecord, now: number): string {
        if (!TERMINAL_RUN_STATUSES.has(run.status)) {
            return formatLiveElapsed(Math.max(0, now - run.created_at_ms));
        }
        return formatDurationMs(run.total_duration_ms);
    }

    onMount(() => {
        try {
            const saved = localStorage.getItem(
                "agrafal-theme",
            ) as ThemeMode | null;
            if (saved === "light" || saved === "dark") {
                applyTheme(saved);
            } else if (
                window.matchMedia("(prefers-color-scheme: dark)").matches
            ) {
                applyTheme("dark");
            } else {
                applyTheme("light");
            }
        } catch {
            applyTheme("light");
        }

        apiKeyConfigured = hasApiKey();
        void loadInitialFromUrl();

        const pollInterval = window.setInterval(() => {
            void refreshHealth(true);
            void refreshRuns(true);
        }, 5000);

        const clockInterval = window.setInterval(() => {
            nowMs = Date.now();
        }, 1000);

        const onPopState = () => {
            void handlePopState();
        };
        window.addEventListener("popstate", onPopState);

        return () => {
            window.clearInterval(pollInterval);
            window.clearInterval(clockInterval);
            window.removeEventListener("popstate", onPopState);
            stopActiveResize?.();
            stopSse();
        };
    });
</script>

<svelte:window
    onkeydown={handleGlobalKeydown}
    onpointerdown={handleGlobalPointerDown}
/>

<div class="app-shell">
    <header class="topbar">
        <div class="topbar-left">
            <div class="brand">
                <span class="brand-name">Agrafal</span>
            </div>

            <nav class="primary-nav" aria-label="Primary view">
                <button
                    type="button"
                    class="nav-tab mono"
                    class:active={activeView === "workspace"}
                    aria-current={activeView === "workspace"
                        ? "page"
                        : undefined}
                    onclick={() => (activeView = "workspace")}
                >
                    Workspace
                </button>
                <button
                    type="button"
                    class="nav-tab mono"
                    class:active={activeView === "big-picture"}
                    aria-current={activeView === "big-picture"
                        ? "page"
                        : undefined}
                    onclick={() => (activeView = "big-picture")}
                    title="Executive fleet overview (b)"
                >
                    Big Picture
                </button>
            </nav>
        </div>

        <div class="topbar-right">
            {#if bannerMessage}
                <div class="toast mono">{bannerMessage}</div>
            {/if}

            <div class="topbar-group">
                <button
                    type="button"
                    class="topbar-btn mono"
                    class:active={opsDrawerOpen && opsDrawerTab === "schedules"}
                    onclick={() => openOps("schedules")}
                    title="Manage cron schedules"
                >
                    Schedules
                </button>
                <button
                    type="button"
                    class="topbar-btn mono"
                    class:active={opsDrawerOpen &&
                        opsDrawerTab === "watermarks"}
                    onclick={() => openOps("watermarks")}
                    title="Inspect and edit workflow watermarks"
                >
                    Watermarks
                </button>
                <button
                    type="button"
                    class="topbar-btn mono"
                    class:active={apiKeyDialogOpen}
                    onclick={() => openAuthDialog(null)}
                    title={apiKeyConfigured
                        ? "API key configured (click to manage)"
                        : "Configure API key"}
                >
                    <span class="key-dot" class:configured={apiKeyConfigured}
                    ></span>
                    API Key
                </button>
            </div>

            <div class="health-pill" title="Server /healthz status">
                <span class="health-dot" class:online={healthOnline}></span>
                <span class="mono">
                    {#if healthOnline && health}
                        healthy · {health.workflows_loaded} wf · {health.active_runs}
                        active
                    {:else}
                        server offline
                    {/if}
                </span>
            </div>

            <div class="shortcuts-anchor">
                <button
                    type="button"
                    class="icon-btn mono"
                    class:active={shortcutsOpen}
                    onclick={() => (shortcutsOpen = !shortcutsOpen)}
                    title="Keyboard shortcuts (?)"
                    aria-label="Keyboard shortcuts"
                    aria-expanded={shortcutsOpen}
                >
                    ?
                </button>
                {#if shortcutsOpen}
                    <div
                        class="shortcuts-popover"
                        role="dialog"
                        aria-label="Keyboard shortcuts"
                    >
                        <div class="shortcuts-title">Shortcuts</div>
                        <dl class="shortcuts-list mono">
                            <div class="shortcut-row">
                                <dt><kbd>b</kbd></dt>
                                <dd>Toggle Big Picture</dd>
                            </div>
                            <div class="shortcut-row">
                                <dt><kbd>f</kbd></dt>
                                <dd>Fit DAG canvas</dd>
                            </div>
                            <div class="shortcut-row">
                                <dt><kbd>r</kbd></dt>
                                <dd>Trigger run</dd>
                            </div>
                            <div class="shortcut-row">
                                <dt><kbd>[</kbd> / <kbd>]</kbd></dt>
                                <dd>Toggle sidebar / inspector</dd>
                            </div>
                            <div class="shortcut-row">
                                <dt><kbd>1</kbd>–<kbd>4</kbd></dt>
                                <dd>Inspector tabs</dd>
                            </div>
                            <div class="shortcut-row">
                                <dt><kbd>Esc</kbd></dt>
                                <dd>Close modal / clear selection</dd>
                            </div>
                        </dl>
                    </div>
                {/if}
            </div>

            <button
                type="button"
                class="theme-btn mono"
                onclick={toggleTheme}
                title="Switch color theme"
            >
                {theme === "light" ? "Dark" : "Light"}
            </button>
        </div>
    </header>

    {#if activeView === "big-picture"}
        <BigPictureView
            {workflows}
            {health}
            {healthOnline}
            {nowMs}
            refreshTick={bigPictureRefreshTick}
            onOpenWorkflow={handleOpenFromBigPicture}
            onTriggerWorkflow={handleTriggerFromBigPicture}
            onOpenOps={openOps}
            onNotify={notify}
            onAuthError={handleAuthRequired}
        />
    {:else}
        <div class="workspace">
            {#if !sidebarCollapsed}
                <aside class="sidebar" style:width="{sidebarWidth}px">
                    <div class="sidebar-section">
                        <div class="sidebar-heading">Workflows</div>
                        {#if workflows.length === 0}
                            <div class="sidebar-empty">No workflows loaded</div>
                        {:else}
                            <ul class="nav-list">
                                {#each workflows as wf (wf)}
                                    <li>
                                        <button
                                            type="button"
                                            class="nav-item"
                                            class:active={selectedWorkflow ===
                                                wf}
                                            onclick={() => selectWorkflow(wf)}
                                        >
                                            <span class="nav-dot"></span>
                                            <span class="nav-label mono">
                                                {wf}
                                            </span>
                                        </button>
                                    </li>
                                {/each}
                            </ul>
                        {/if}
                    </div>

                    <div class="sidebar-section runs-section">
                        <div class="sidebar-heading-row">
                            <span class="sidebar-heading">Recent Runs</span>
                            <button
                                type="button"
                                class="icon-link mono"
                                onclick={() => void refreshRuns()}
                                title="Refresh runs"
                            >
                                ↻
                            </button>
                        </div>

                        <div
                            class="filter-pills"
                            role="group"
                            aria-label="Filter runs by status"
                        >
                            {#each RUN_STATUS_FILTERS as filter (filter)}
                                <button
                                    type="button"
                                    class="filter-pill mono"
                                    class:active={runStatusFilter === filter}
                                    aria-pressed={runStatusFilter === filter}
                                    onclick={() => setRunStatusFilter(filter)}
                                >
                                    {filter}
                                </button>
                            {/each}
                        </div>

                        {#if runs.length === 0}
                            <div class="sidebar-empty">
                                {runStatusFilter === "All"
                                    ? "No runs recorded yet"
                                    : `No ${runStatusFilter.toLowerCase()} runs`}
                            </div>
                        {:else}
                            <ul class="run-list">
                                {#each runs as run (run.run_id)}
                                    <li>
                                        <button
                                            type="button"
                                            class="run-item"
                                            class:active={activeRun?.run_id ===
                                                run.run_id}
                                            onclick={() => selectRun(run)}
                                        >
                                            <div class="run-row-top">
                                                <span
                                                    class="run-status-pill mono status-{run.status.toLowerCase()}"
                                                >
                                                    {run.status}
                                                </span>
                                                <span class="run-time mono">
                                                    {formatRelativeTime(
                                                        run.created_at_ms,
                                                        nowMs,
                                                    )}
                                                </span>
                                            </div>
                                            <div class="run-id mono">
                                                {run.run_id}
                                            </div>
                                            <div class="run-row-bottom mono">
                                                <span>
                                                    {Object.keys(
                                                        run.node_results,
                                                    ).length} nodes
                                                </span>
                                                <span>
                                                    {runItemDurationLabel(
                                                        run,
                                                        nowMs,
                                                    )}
                                                </span>
                                            </div>
                                        </button>
                                    </li>
                                {/each}
                            </ul>
                        {/if}
                    </div>
                </aside>

                <div
                    class="resize-handle"
                    class:active={resizingPane === "sidebar"}
                    role="separator"
                    aria-orientation="vertical"
                    aria-label="Resize sidebar"
                    onpointerdown={(e) => startResize("sidebar", e)}
                ></div>
            {/if}

            <main class="main-stage">
                <div class="stage-toolbar">
                    <div class="toolbar-left">
                        <button
                            type="button"
                            class="pane-toggle mono"
                            class:collapsed={sidebarCollapsed}
                            onclick={() =>
                                (sidebarCollapsed = !sidebarCollapsed)}
                            title="Toggle sidebar ([)"
                            aria-label="Toggle sidebar"
                        >
                            [
                        </button>
                        <h1 class="workflow-title">
                            {selectedWorkflow ?? "—"}
                        </h1>
                        {#if graph}
                            <span class="id-chip mono">
                                {graph.workflow_id}
                            </span>
                            <span class="stat-chip mono">
                                {graph.nodes.length} tasks · {graph.edges
                                    .length} edges
                            </span>
                            {#if graph.default_schedule}
                                <button
                                    type="button"
                                    class="stat-chip stat-chip-btn mono"
                                    onclick={() => openOps("schedules")}
                                    title="Open schedules (default UTC cron)"
                                >
                                    cron: {graph.default_schedule}
                                </button>
                            {/if}
                        {/if}
                        {#if activeRun}
                            <span class="run-chip mono">
                                run: {activeRun.run_id.slice(0, 14)}… · {activeRun.status}
                            </span>
                        {/if}
                    </div>

                    <div class="toolbar-actions">
                        {#if activeRun && !isActiveRunTerminal}
                            <button
                                type="button"
                                class="action-secondary"
                                onclick={handleCancelRun}
                            >
                                Cancel Run
                            </button>
                        {/if}
                        {#if canResumeActiveRun}
                            <button
                                type="button"
                                class="action-secondary"
                                onclick={openResumeModal}
                            >
                                Resume Checkpoint
                            </button>
                        {/if}
                        {#if activeRun}
                            <button
                                type="button"
                                class="action-secondary"
                                disabled={!selectedWorkflow}
                                onclick={openRerunModal}
                                title="Re-run with this run's input context"
                            >
                                Re-run
                            </button>
                        {/if}
                        <button
                            type="button"
                            class="action-primary"
                            disabled={!selectedWorkflow}
                            onclick={openTriggerModal}
                        >
                            Trigger Run
                        </button>
                        <button
                            type="button"
                            class="pane-toggle mono"
                            class:collapsed={inspectorCollapsed}
                            onclick={() =>
                                (inspectorCollapsed = !inspectorCollapsed)}
                            title="Toggle inspector (])"
                            aria-label="Toggle inspector"
                        >
                            ]
                        </button>
                    </div>
                </div>

                {#if activeRun}
                    <div class="run-progress-strip">
                        <div class="run-progress-meta mono">
                            <div class="run-progress-left">
                                <span
                                    class="run-live-dot"
                                    class:running={!isActiveRunTerminal}
                                    class:failed={activeRun.status ===
                                        "Failed" ||
                                        activeRun.status === "TimedOut"}
                                ></span>
                                <span class="run-progress-status">
                                    {activeRun.status}
                                </span>
                                <span class="run-progress-sep">·</span>
                                <span>
                                    {runCompletedTasks}/{runTotalTasks} tasks
                                </span>
                                {#if !isActiveRunTerminal && runRunningTasks > 0}
                                    <span class="run-progress-sep">·</span>
                                    <span>{runRunningTasks} active</span>
                                {/if}
                            </div>
                            <div class="run-progress-right">
                                <span>{activeRunElapsedLabel}</span>
                            </div>
                        </div>
                        <div
                            class="run-progress-track"
                            role="progressbar"
                            aria-valuenow={runProgressPercent}
                            aria-valuemin={0}
                            aria-valuemax={100}
                            aria-label="Run progress"
                        >
                            {#if !isActiveRunTerminal && runProgressPercent === 0}
                                <div
                                    class="run-progress-fill indeterminate"
                                ></div>
                            {:else}
                                <div
                                    class="run-progress-fill"
                                    style:width="{runProgressPercent}%"
                                ></div>
                            {/if}
                        </div>
                    </div>
                {/if}

                <DagCanvas
                    {graph}
                    nodeStates={liveNodeStates}
                    {selectedNodeId}
                    {direction}
                    {fitSignal}
                    onSelectNode={(id) => (selectedNodeId = id)}
                    onDirectionChange={(dir) => (direction = dir)}
                    onCopyMermaid={selectedWorkflow
                        ? handleCopyMermaid
                        : undefined}
                />
            </main>

            {#if !inspectorCollapsed}
                <div
                    class="resize-handle"
                    class:active={resizingPane === "inspector"}
                    role="separator"
                    aria-orientation="vertical"
                    aria-label="Resize inspector"
                    onpointerdown={(e) => startResize("inspector", e)}
                ></div>

                <InspectorPanel
                    {graph}
                    {selectedNode}
                    {selectedNodeState}
                    nodeStates={liveNodeStates}
                    {activeRun}
                    contextData={liveContext}
                    {events}
                    activeTab={inspectorTab}
                    onTabChange={(tab) => (inspectorTab = tab)}
                    onSelectNode={(id) => (selectedNodeId = id)}
                    {isRunningSubgraph}
                    onRunFromNode={handleRunFromNode}
                    width={inspectorWidth}
                />
            {/if}
        </div>
    {/if}
</div>

{#if modalMode && selectedWorkflow}
    <RunModal
        mode={modalMode}
        workflowName={selectedWorkflow}
        initialJson={modalInitialJson}
        busy={modalBusy}
        onClose={closeModal}
        onSubmit={async (payload, key) => {
            await handleModalSubmit(payload, key);
            bigPictureRefreshTick += 1;
        }}
    />
{/if}

<OpsDrawer
    open={opsDrawerOpen}
    initialTab={opsDrawerTab}
    {workflows}
    {selectedWorkflow}
    onClose={() => {
        opsDrawerOpen = false;
        bigPictureRefreshTick += 1;
    }}
    onNotify={notify}
    onAuthError={handleAuthRequired}
/>

<ApiKeyDialog
    open={apiKeyDialogOpen}
    reason={apiKeyReason}
    onClose={() => {
        apiKeyDialogOpen = false;
        apiKeyReason = null;
        authPromptDismissed = true;
    }}
    onSaved={handleApiKeySaved}
/>

<style>
    .app-shell {
        height: 100%;
        display: flex;
        flex-direction: column;
        background: var(--bg);
    }

    .topbar {
        height: 50px;
        flex-shrink: 0;
        padding: 0 16px;
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        background: var(--surface);
        border-bottom: 1px solid var(--border);
    }

    .topbar-left {
        display: flex;
        align-items: center;
        gap: 14px;
        flex-shrink: 0;
    }

    .brand {
        display: flex;
        align-items: center;
        gap: 8px;
        color: var(--text-primary);
        flex-shrink: 0;
    }

    .primary-nav {
        display: inline-flex;
        align-items: center;
        padding: 2px;
        border-radius: 6px;
        border: 1px solid var(--border);
        background: var(--bg);
        gap: 2px;
    }

    .nav-tab {
        border: none;
        background: transparent;
        color: var(--text-muted);
        font-size: 11px;
        font-weight: 500;
        padding: 4px 10px;
        border-radius: 4px;
        transition:
            background-color 120ms ease,
            color 120ms ease;
    }

    .nav-tab:hover {
        color: var(--text-primary);
    }

    .nav-tab.active {
        background: var(--accent);
        color: var(--accent-fg);
    }

    .brand-name {
        font-weight: 600;
        font-size: 14px;
        letter-spacing: -0.02em;
    }

    .brand-tag {
        font-size: 10.5px;
        color: var(--text-muted);
        padding: 1px 6px;
        border-radius: 4px;
        border: 1px solid var(--border);
        background: var(--bg);
    }

    .topbar-right {
        display: flex;
        align-items: center;
        gap: 8px;
        min-width: 0;
    }

    .topbar-group {
        display: flex;
        align-items: center;
        gap: 6px;
    }

    .topbar-btn {
        display: inline-flex;
        align-items: center;
        gap: 6px;
        padding: 5px 9px;
        border-radius: 5px;
        border: 1px solid var(--border);
        background: var(--bg);
        color: var(--text-primary);
        font-size: 11px;
        white-space: nowrap;
        transition:
            border-color 120ms ease,
            background-color 120ms ease;
    }

    .topbar-btn:hover,
    .topbar-btn.active {
        border-color: var(--accent);
        background: var(--surface-subtle);
    }

    .key-dot {
        width: 6px;
        height: 6px;
        border-radius: 999px;
        border: 1.5px solid var(--text-muted);
        background: transparent;
        flex-shrink: 0;
    }

    .key-dot.configured {
        border-color: var(--accent);
        background: var(--accent);
    }

    .toast {
        font-size: 11px;
        padding: 4px 10px;
        border-radius: 5px;
        border: 1px solid var(--accent);
        background: var(--surface-subtle);
        color: var(--text-primary);
        max-width: 280px;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
        animation: fade-in 120ms ease;
    }

    .health-pill {
        display: flex;
        align-items: center;
        gap: 7px;
        padding: 4px 10px;
        border-radius: 999px;
        border: 1px solid var(--border);
        background: var(--bg);
        font-size: 11px;
        color: var(--text-muted);
        white-space: nowrap;
    }

    .health-dot {
        width: 7px;
        height: 7px;
        border-radius: 999px;
        border: 1.5px solid var(--text-muted);
        background: transparent;
        flex-shrink: 0;
    }

    .health-dot.online {
        border-color: var(--accent);
        background: var(--accent);
    }

    .shortcuts-anchor {
        position: relative;
    }

    .icon-btn {
        width: 27px;
        height: 27px;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        border-radius: 5px;
        border: 1px solid var(--border);
        background: var(--bg);
        color: var(--text-muted);
        font-size: 11px;
        transition:
            border-color 120ms ease,
            color 120ms ease;
    }

    .icon-btn:hover,
    .icon-btn.active {
        border-color: var(--accent);
        color: var(--text-primary);
    }

    .shortcuts-popover {
        position: absolute;
        top: calc(100% + 8px);
        right: 0;
        z-index: 40;
        width: 236px;
        padding: 12px;
        border-radius: 7px;
        border: 1px solid var(--border);
        background: var(--surface);
        box-shadow: var(--shadow-md);
        animation: fade-in 120ms ease;
    }

    .shortcuts-title {
        font-size: 10.5px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        color: var(--text-muted);
        margin-bottom: 8px;
    }

    .shortcuts-list {
        margin: 0;
        display: flex;
        flex-direction: column;
        gap: 6px;
        font-size: 11px;
    }

    .shortcut-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 10px;
    }

    .shortcut-row dt {
        color: var(--text-primary);
        white-space: nowrap;
    }

    .shortcut-row dd {
        margin: 0;
        color: var(--text-muted);
        text-align: right;
    }

    .shortcut-row kbd {
        display: inline-block;
        padding: 1px 5px;
        border-radius: 3px;
        border: 1px solid var(--border);
        background: var(--bg);
        font-size: 10px;
        color: var(--text-primary);
    }

    .theme-btn {
        padding: 5px 10px;
        border-radius: 5px;
        border: 1px solid var(--border);
        background: var(--bg);
        color: var(--text-primary);
        font-size: 11px;
        white-space: nowrap;
    }

    .theme-btn:hover {
        border-color: var(--accent);
    }

    .workspace {
        flex: 1;
        min-height: 0;
        display: flex;
        overflow: hidden;
    }

    .sidebar {
        flex-shrink: 0;
        height: 100%;
        display: flex;
        flex-direction: column;
        background: var(--surface);
        border-right: 1px solid var(--border);
        min-width: 200px;
        max-width: 380px;
    }

    .resize-handle {
        width: 4px;
        flex-shrink: 0;
        cursor: col-resize;
        background: transparent;
        position: relative;
        z-index: 10;
        margin: 0 -2px;
        transition: background-color 120ms ease;
    }

    .resize-handle:hover,
    .resize-handle.active {
        background: var(--accent);
    }

    .sidebar-section {
        padding: 14px 12px;
        border-bottom: 1px solid var(--border);
    }

    .runs-section {
        flex: 1;
        min-height: 0;
        display: flex;
        flex-direction: column;
        border-bottom: none;
    }

    .sidebar-heading-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        margin-bottom: 8px;
    }

    .sidebar-heading {
        font-size: 10.5px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        color: var(--text-muted);
        margin-bottom: 8px;
    }

    .sidebar-heading-row .sidebar-heading {
        margin-bottom: 0;
    }

    .filter-pills {
        display: flex;
        align-items: center;
        flex-wrap: wrap;
        gap: 2px;
        margin-bottom: 8px;
        padding: 2px;
        border-radius: 5px;
        border: 1px solid var(--border);
        background: var(--bg);
    }

    .filter-pill {
        flex: 1 0 auto;
        border: none;
        background: transparent;
        color: var(--text-muted);
        font-size: 10px;
        padding: 3px 5px;
        border-radius: 3px;
        white-space: nowrap;
        text-align: center;
        transition:
            background-color 120ms ease,
            color 120ms ease;
    }

    .filter-pill:hover {
        color: var(--text-primary);
    }

    .filter-pill.active {
        background: var(--accent);
        color: var(--accent-fg);
        font-weight: 500;
    }

    .icon-link {
        border: none;
        background: transparent;
        color: var(--text-muted);
        font-size: 13px;
        padding: 2px 5px;
        border-radius: 4px;
    }

    .icon-link:hover {
        color: var(--text-primary);
        background: var(--surface-subtle);
    }

    .sidebar-empty {
        font-size: 12px;
        color: var(--text-muted);
        padding: 6px 4px;
    }

    .nav-list,
    .run-list {
        list-style: none;
        margin: 0;
        padding: 0;
        display: flex;
        flex-direction: column;
        gap: 4px;
    }

    .run-list {
        flex: 1;
        overflow-y: auto;
        padding-right: 2px;
    }

    .nav-item {
        width: 100%;
        display: flex;
        align-items: center;
        gap: 8px;
        padding: 7px 9px;
        border-radius: 5px;
        border: 1px solid transparent;
        background: transparent;
        text-align: left;
        color: var(--text-muted);
        font-size: 12px;
        transition:
            background-color 120ms ease,
            color 120ms ease;
    }

    .nav-item:hover {
        background: var(--surface-subtle);
        color: var(--text-primary);
    }

    .nav-item.active {
        background: var(--surface-subtle);
        border-color: var(--border);
        color: var(--text-primary);
        font-weight: 500;
    }

    .nav-dot {
        width: 6px;
        height: 6px;
        border-radius: 999px;
        background: var(--border);
        flex-shrink: 0;
    }

    .nav-item.active .nav-dot {
        background: var(--accent);
    }

    .nav-label {
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .run-item {
        width: 100%;
        padding: 8px 9px;
        border-radius: 5px;
        border: 1px solid var(--border);
        background: var(--bg);
        text-align: left;
        display: flex;
        flex-direction: column;
        gap: 4px;
        transition: border-color 120ms ease;
    }

    .run-item:hover,
    .run-item.active {
        border-color: var(--accent);
    }

    .run-row-top,
    .run-row-bottom {
        display: flex;
        align-items: center;
        justify-content: space-between;
        font-size: 10px;
        color: var(--text-muted);
    }

    .run-status-pill {
        font-size: 10px;
        padding: 1px 6px;
        border-radius: 4px;
        border: 1px solid var(--border);
        background: var(--surface);
        color: var(--text-primary);
    }

    .run-status-pill.status-failed,
    .run-status-pill.status-timedout {
        background: var(--accent);
        border-color: var(--accent);
        color: var(--accent-fg);
    }

    .run-id {
        font-size: 10.5px;
        color: var(--text-primary);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .main-stage {
        flex: 1;
        min-width: 0;
        display: flex;
        flex-direction: column;
    }

    .stage-toolbar {
        height: 50px;
        flex-shrink: 0;
        padding: 0 12px;
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 10px;
        background: var(--surface);
        border-bottom: 1px solid var(--border);
    }

    .toolbar-left {
        display: flex;
        align-items: center;
        gap: 7px;
        min-width: 0;
        overflow: hidden;
    }

    .pane-toggle {
        width: 26px;
        height: 26px;
        flex-shrink: 0;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        border-radius: 4px;
        border: 1px solid var(--border);
        background: var(--bg);
        color: var(--text-muted);
        font-size: 11px;
        transition:
            border-color 120ms ease,
            color 120ms ease,
            background-color 120ms ease;
    }

    .pane-toggle:hover,
    .pane-toggle.collapsed {
        border-color: var(--accent);
        color: var(--text-primary);
        background: var(--surface-subtle);
    }

    .workflow-title {
        margin: 0;
        font-size: 14px;
        font-weight: 600;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .id-chip,
    .stat-chip,
    .run-chip {
        font-size: 11px;
        padding: 2px 7px;
        border-radius: 4px;
        border: 1px solid var(--border);
        background: var(--bg);
        color: var(--text-muted);
        white-space: nowrap;
        flex-shrink: 0;
    }

    .stat-chip-btn {
        transition:
            border-color 120ms ease,
            color 120ms ease,
            background-color 120ms ease;
    }

    .stat-chip-btn:hover {
        border-color: var(--accent);
        color: var(--text-primary);
        background: var(--surface-subtle);
    }

    .run-chip {
        border-color: var(--accent);
        color: var(--text-primary);
    }

    .toolbar-actions {
        display: flex;
        align-items: center;
        gap: 7px;
        flex-shrink: 0;
    }

    .action-primary,
    .action-secondary {
        padding: 6px 12px;
        border-radius: 5px;
        font-size: 12px;
        font-weight: 500;
        white-space: nowrap;
        transition:
            opacity 120ms ease,
            border-color 120ms ease;
    }

    .action-primary {
        border: 1px solid var(--accent);
        background: var(--accent);
        color: var(--accent-fg);
    }

    .action-primary:hover:not(:disabled) {
        opacity: 0.9;
    }

    .action-secondary {
        border: 1px solid var(--border);
        background: var(--surface-subtle);
        color: var(--text-primary);
    }

    .action-secondary:hover:not(:disabled) {
        border-color: var(--accent);
    }

    .action-primary:disabled,
    .action-secondary:disabled {
        opacity: 0.5;
        cursor: not-allowed;
    }

    .run-progress-strip {
        flex-shrink: 0;
        background: var(--surface-subtle);
        border-bottom: 1px solid var(--border);
        display: flex;
        flex-direction: column;
    }

    .run-progress-meta {
        height: 26px;
        padding: 0 14px;
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 10px;
        font-size: 10.5px;
        color: var(--text-muted);
    }

    .run-progress-left,
    .run-progress-right {
        display: flex;
        align-items: center;
        gap: 7px;
    }

    .run-progress-status {
        color: var(--text-primary);
        font-weight: 500;
    }

    .run-progress-sep {
        opacity: 0.5;
    }

    .run-live-dot {
        width: 6px;
        height: 6px;
        border-radius: 999px;
        background: var(--accent);
        flex-shrink: 0;
    }

    .run-live-dot.running {
        animation: pulse-subtle 1.2s ease-in-out infinite;
    }

    .run-live-dot.failed {
        background: transparent;
        border: 1.5px solid var(--accent);
    }

    .run-progress-track {
        height: 2px;
        width: 100%;
        background: var(--border);
        overflow: hidden;
    }

    .run-progress-fill {
        height: 100%;
        background: var(--accent);
        transition: width 200ms ease;
    }

    .run-progress-fill.indeterminate {
        width: 35%;
        animation: progress-indeterminate 1.4s ease-in-out infinite;
    }
</style>
