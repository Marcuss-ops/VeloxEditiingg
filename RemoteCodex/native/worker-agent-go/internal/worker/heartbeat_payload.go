package worker

// heartbeat_payload.go owns the construction and serialization of a single
// Heartbeat proto message. It deliberately does NOT manage a ticker and
// does NOT implement any retry/backoff logic — those concerns live in
// heartbeat_loop.go (orchestration) and heartbeat_intervals.go (intervals).

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"time"

	"velox-shared/controltransport"
	pb "velox-shared/controltransport/pb"
	"velox-worker-agent/internal/telemetry"

	"google.golang.org/protobuf/types/known/structpb"
)

// sendHeartbeat sends a single heartbeat to the master via transport.Send().
// Capabilities are derived from Worker.capabilitiesMap() —
// the same single helper buildHello uses. Any wire-shape change
// touches ONE function; hello and heartbeat stay in lock-step.
func (w *Worker) sendHeartbeat(ctx context.Context) error {
	status := w.Status()

	// Build typed Heartbeat proto directly instead of map payload.
	hb := &pb.Heartbeat{
		WorkerName:      w.workerName(func() string { h, _ := os.Hostname(); return h }()),
		WorkerStatus:    string(status),
		Status:          string(status),
		CodeVersion:     w.version,
		BundleVersion:   w.config.BundleVersion,
		BundleHash:      w.config.BundleHash,
		ProtocolVersion: w.config.ProtocolVersion,
		EngineVersion:   w.config.EngineVersion,
		JobsCompleted:   w.tasksCompleted.Load(),
		JobsFailed:      w.tasksFailed.Load(),
	}

	// Collect dynamic extra fields (recent_logs, capabilities, active_jobs,
	// resources, current_job) into Heartbeat.Extra as structpb.Struct.
	extraMap := make(map[string]interface{})

	readySnap := telemetry.GlobalReady().Snapshot()
	readyReasons := make([]interface{}, 0, len(readySnap.NotReadyReasons()))
	for _, reason := range readySnap.NotReadyReasons() {
		readyReasons = append(readyReasons, reason)
	}
	extraMap["readiness"] = map[string]interface{}{
		"status":  map[bool]string{true: "ok", false: "not_ready"}[readySnap.IsReady()],
		"reasons": readyReasons,
		"detail":  readySnap.DetailMap(),
	}

	recentLogs, recentErrors := w.recentLogs.Snapshot(300, 100)
	if len(recentLogs) > 0 {
		extraMap["recent_logs"] = recentLogs
		extraMap["recent_logs_count"] = len(recentLogs)
	}
	if len(recentErrors) > 0 {
		extraMap["recent_errors"] = recentErrors
		extraMap["recent_errors_count"] = len(recentErrors)
	}

	hostname := ""
	if h, err := os.Hostname(); err == nil {
		hostname = h
	}
	extraMap["capabilities"] = w.capabilitiesMap(hostname)
	extraMap["worker_id"] = w.config.WorkerID
	if image := strings.TrimSpace(os.Getenv("VELOX_WORKER_IMAGE")); image != "" {
		if at := strings.LastIndex(image, "@"); at >= 0 {
			extraMap["image_digest"] = strings.TrimPrefix(image[at+1:], "sha256:")
		}
	}
	if desired := strings.TrimSpace(os.Getenv("VELOX_DESIRED_VERSION")); desired != "" {
		extraMap["desired_version"] = desired
	}
	if state := strings.TrimSpace(os.Getenv("VELOX_DEPLOYMENT_STATE")); state != "" {
		extraMap["deployment_state"] = state
	}

	w.activeTasksMu.RLock()
	activeJobList := make([]map[string]interface{}, 0, len(w.activeTasks))
	var primaryJobID string
	var renderActive, prefetchActive, publisherActive int32
	for _, at := range w.activeTasks {
		if at == nil || at.Task == nil {
			continue
		}
		if primaryJobID == "" {
			primaryJobID = at.JobID
		}
		jobInfo := map[string]interface{}{
			"job_id":      at.JobID,
			"task_id":     at.TaskID,
			"attempt_id":  at.AttemptID,
			"job_run_id":  "",
			"job_type":    at.Task.ExecutorID,
			"executor_id": at.Task.ExecutorID,
			"priority":    0,
			"lease_id":    at.LeaseID,
			"attempt":     at.Task.AttemptNumber,
			"status":      "RUNNING",
			"started_at":  at.StartedAt.UTC().Format(time.RFC3339Nano),
		}
		if at.AttemptEvents != nil {
			jobInfo["canonical_attempt_events"] = at.AttemptEvents.Snapshot()
		}
		if at.Milestones != nil {
			jobInfo["attempt_milestones"] = at.Milestones.Snapshot()
		}
		// Fase E2: surface the per-attempt intermediate-file profiling
		// summary (totals + write-then-read candidates) on the same additive
		// jobInfo key pattern as canonical_attempt_events, so the master's
		// observability stack can aggregate avoidable re-read I/O.
		if at.ArtifactGraph != nil {
			jobInfo["artifact_graph"] = at.ArtifactGraph.Summary()
		}
		if !at.Progress.LastProgressAt.IsZero() {
			jobInfo["progress_percent"] = at.Progress.Percent
			jobInfo["progress_scene"] = at.Progress.Scene
			jobInfo["progress_total"] = at.Progress.TotalScenes
			jobInfo["progress_segment"] = at.Progress.Segment
			jobInfo["progress_total_segments"] = at.Progress.TotalSegments
			jobInfo["segment_completed"] = at.Progress.SegmentCompleted
			jobInfo["progress_phase"] = at.Progress.Phase
			jobInfo["progress_stage"] = at.Progress.Stage
			if at.OperationalPhase != "" {
				jobInfo["operational_phase"] = at.OperationalPhase
			}
			jobInfo["frames_encoded"] = at.Progress.FramesEncoded
			jobInfo["frames_decoded"] = at.Progress.FramesDecoded
			jobInfo["frames_composited"] = at.Progress.FramesComposited
			jobInfo["ffmpeg_speed_x"] = at.Progress.FfmpegSpeedX
			jobInfo["elapsed_ms"] = at.Progress.ElapsedMS
			jobInfo["last_progress_at"] = at.Progress.LastProgressAt.UTC().Format(time.RFC3339Nano)
			jobInfo["progress_metrics"] = at.Progress.CumulativeMetrics
		}
		activeJobList = append(activeJobList, jobInfo)
		// Per-job-type slot occupancy (under the same RLock).
		switch at.OperationalPhase {
		case PhasePrefetching, PhaseVerifyingAssets, PhaseWaitingRuntimeAssets, PhaseMaterializing, PhaseBuildingPlan:
			prefetchActive++
		case PhaseRendering, PhaseFinalizing, PhaseOutputReady:
			renderActive++
		case PhasePublishing, PhaseCommitWait, PhaseDone:
			publisherActive++
		}
	}
	w.activeTasksMu.RUnlock()

	// Send the complete current list, including an explicit empty list when
	// the worker becomes idle. Omitting the key would make the master retain
	// the previous active_jobs projection indefinitely.
	extraMap["active_jobs"] = activeJobList
	extraMap["active_tasks"] = len(activeJobList)
	for phase, key := range map[TaskPhase]string{
		PhaseRender: "render_slots", PhasePrefetch: "prefetch_slots", PhasePublisher: "publisher_slots",
	} {
		if limiter := w.phaseLimiterFor(phase); limiter != nil {
			active, max := limiter.Stats()
			extraMap[key] = max
			switch phase {
			case PhaseRender:
				extraMap["render_slots_active"] = active
			case PhasePrefetch:
				extraMap["prefetch_slots_active"] = active
			case PhasePublisher:
				extraMap["publisher_slots_active"] = active
			}
		}
	}
	extraMap["asset_prewarm_concurrency"] = w.assetPrewarmConcurrency()
	if w.concurrencyLimiter != nil {
		extraMap["task_slots"] = w.concurrencyLimiter.MaxActiveJobs()
	}

	// Attach typed WorkerResourceCounters. Keep the legacy Extra mirror
	// below as well so older registry/debug consumers remain compatible.
	// The sampler does NOT own concurrency state (see SampledResources
	// doc): we advertise the real task list and limiter cap on a private
	// copy so the typed proto and the legacy resources wire map both
	// carry correct values without racing the sampler loop (Latest()
	// returns the shared atomic slot, which must not be mutated).
	if w.sampler != nil {
		if snap := w.sampler.Latest(); snap != nil {
			snapCopy := *snap
			snapCopy.ActiveTasks = int32(len(activeJobList))
			if w.concurrencyLimiter != nil {
				snapCopy.TaskSlots = int32(w.concurrencyLimiter.MaxActiveJobs())
			}
			// EffectiveCpuCores from host snapshot.
			if host := w.sampler.Host(); host != nil {
				snapCopy.EffectiveCpuCores = host.EffectiveCpuCores
			}
			// Per-job-type slot occupancy (computed under RLock above).
			snapCopy.RenderJobsActive = renderActive
			snapCopy.PrefetchJobsActive = prefetchActive
			snapCopy.PublisherJobsActive = publisherActive
			hb.Resources = snapCopy.ToProto()
			if m := snapCopy.ToWireMap(); m != nil {
				extraMap["resources"] = m
			}
			// Prometheus FD gauges — updated every heartbeat cycle.
			telemetry.GetPrometheusMetrics().SetFileDescriptorMetrics(
				snapCopy.OpenFileDescriptors,
				snapCopy.MaxFileDescriptors,
				snapCopy.FDUtilizationRatio,
			)
			// ffmpeg_processes is intentionally carried in the dynamic
			// Extra map for compatibility with the existing protobuf
			// schema; the master registry/store already preserves it.
			extraMap["ffmpeg_processes"] = snapCopy.FFmpegProcesses
		}
	}
	hb.CurrentJob = primaryJobID
	hb.ActiveJobsCount = int32(len(activeJobList))

	// Admission controller diagnostics — surfaced in the Extra map so the
	// master can display RSS pressure and throttle state per worker.
	if w.admissionController != nil {
		rssPct := w.admissionController.RSSPressurePercent()
		rssBytes := w.admissionController.CurrentRSSBytes()
		throttledRender := w.admissionController.IsThrottled(ResourceRender)
		throttledPrefetch := w.admissionController.IsThrottled(ResourcePrefetch)
		throttledPublish := w.admissionController.IsThrottled(ResourcePublish)
		extraMap["admission_rss_pressure_pct"] = rssPct
		extraMap["admission_peak_rss_bytes"] = w.admissionController.PeakRSSBytes()
		extraMap["admission_rejections"] = w.admissionController.AdmissionRejections()
		extraMap["admission_backpressure_events"] = w.admissionController.BackpressureEvents()
		extraMap["admission_throttled_render"] = throttledRender
		extraMap["admission_throttled_prefetch"] = throttledPrefetch
		extraMap["admission_throttled_publish"] = throttledPublish
		// Prometheus gauges — updated every heartbeat so /metrics shows
		// real-time RSS pressure and throttle state.
		telemetry.GetPrometheusMetrics().SetAdmissionDiagnostics(
			rssPct, rssBytes, throttledRender, throttledPrefetch, throttledPublish,
		)
	}

	// Canonical typed telemetry snapshot: sequence, leases, cache, download
	// queue, render active, disk free and the release certificate. The master
	// gates it (out-of-sequence / stale / worker mismatch / unsupported
	// schema) and uses it as the typed state source instead of free-form
	// metrics. Rides in the Extra map as a JSON-shaped block, same as the
	// release_identity capabilities block.
	extraMap[controltransport.TelemetrySnapshotExtraKey] = w.buildTelemetrySnapshot().AsMap()

	// Serialize extra map to structpb.Struct.
	if len(extraMap) > 0 {
		// Structpb accepts JSON-shaped values only.  Several heartbeat
		// fields are naturally built as []string or typed maps; passing
		// those directly makes NewStruct fail and silently drops the whole
		// Extra payload (including active_jobs and resources).  Normalize
		// through JSON so the complete heartbeat survives protobuf encoding.
		if normalized, err := jsonCompatibleMap(extraMap); err == nil {
			if extra, err := structpb.NewStruct(normalized); err == nil {
				hb.Extra = extra
			}
		} else {
			w.logger.Warn("[HEARTBEAT] extra payload omitted: %v", err)
		}
	}

	msg := controltransport.NewTypedMessage(
		controltransport.MsgHeartbeat,
		w.config.WorkerID,
		w.config.ProtocolVersion,
		hb,
	)

	if err := w.transport.Send(ctx, msg); err != nil {
		return err
	}
	return nil
}

// jsonCompatibleMap normalises a Go map with mixed value types into one that
// structpb.NewStruct can consume. Implemented as a JSON round-trip and shared
// exclusively by sendHeartbeat (in this file).
func jsonCompatibleMap(input map[string]interface{}) (map[string]interface{}, error) {
	encoded, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	var normalized map[string]interface{}
	if err := json.Unmarshal(encoded, &normalized); err != nil {
		return nil, err
	}
	return normalized, nil
}
