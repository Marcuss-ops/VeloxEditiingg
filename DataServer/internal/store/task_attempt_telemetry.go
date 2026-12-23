package store

import (
	"encoding/json"
	"strconv"
	"strings"
)

// TaskAttemptTelemetry is the bounded, safe-to-project portion of a worker's
// durable execution report. The live worker_task_runtime row is intentionally
// deleted after completion; this data is read from task_attempt_reports.
type TaskAttemptTelemetry struct {
	WallClockMS      *float64                     `json:"wall_clock_ms"`
	Waterfall        []TaskAttemptWaterfallPhase  `json:"waterfall"`
	AssetPreparation *TaskAttemptAssetPreparation `json:"asset_preparation"`
	Phases           []TaskAttemptPhase           `json:"phases,omitempty"`
}

// TaskAttemptPhase is the bounded, safe projection of one worker phase event.
// Detailed reports can contain thousands of events, so the read model keeps
// only the newest 100 while retaining failures and their diagnostic message.
type TaskAttemptPhase struct {
	PhaseOrder   int    `json:"phase_order"`
	Component    string `json:"component"`
	Action       string `json:"action"`
	DurationMS   int64  `json:"duration_ms"`
	Status       string `json:"status"`
	ErrorCode    string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
	StartedAt    string `json:"started_at,omitempty"`
	CompletedAt  string `json:"completed_at,omitempty"`
}

type TaskAttemptWaterfallPhase struct {
	Name        string `json:"name"`
	DurationMS  *int64 `json:"duration_ms"`
	StartedAt   string `json:"started_at,omitempty"`
	CompletedAt string `json:"completed_at,omitempty"`
}

type TaskAttemptAssetPreparation struct {
	AssetsRequired       *int64 `json:"assets_required"`
	AssetsUnique         *int64 `json:"assets_unique"`
	CacheHits            *int64 `json:"cache_hits"`
	CacheMisses          *int64 `json:"cache_misses"`
	ReadyBeforeAttempt   *int64 `json:"ready_before_attempt"`
	DownloadedDuringRun  *int64 `json:"downloaded_during_attempt"`
	CacheLookupMS        *int64 `json:"cache_lookup_ms"`
	DownloadWallMS       *int64 `json:"download_wall_ms"`
	DownloadWorkMS       *int64 `json:"download_work_ms"`
	HashVerifyMS         *int64 `json:"hash_verify_ms"`
	MaterializeLocalMS   *int64 `json:"materialize_local_ms"`
	CacheHitBytes        *int64 `json:"cache_hit_bytes"`
	CacheMissBytes       *int64 `json:"cache_miss_bytes"`
	RuntimeDownloads     *int64 `json:"runtime_downloads"`
	RuntimeDownloadBytes *int64 `json:"runtime_download_bytes"`
	RequiredAssetBytes   *int64 `json:"required_asset_bytes"`
}

type attemptReportTelemetry struct {
	ExecutionMetrics map[string]json.RawMessage `json:"executionMetrics"`
	Phases           []struct {
		PhaseOrder   int             `json:"phaseOrder"`
		Component    string          `json:"component"`
		Action       string          `json:"action"`
		DurationMS   json.RawMessage `json:"durationMs"`
		Status       string          `json:"status"`
		ErrorCode    string          `json:"errorCode"`
		ErrorMessage string          `json:"errorMessage"`
		StartedAt    string          `json:"startedAt"`
		CompletedAt  string          `json:"completedAt"`
	} `json:"phaseTimings"`
	Waterfall []struct {
		Name        string          `json:"name"`
		DurationMS  json.RawMessage `json:"durationMs"`
		StartedAt   string          `json:"startedAt"`
		CompletedAt string          `json:"completedAt"`
	} `json:"waterfall"`
	AssetPreparation map[string]json.RawMessage `json:"assetPreparation"`
}

func parseTaskAttemptTelemetry(raw string) *TaskAttemptTelemetry {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var report attemptReportTelemetry
	if err := json.Unmarshal([]byte(raw), &report); err != nil {
		return nil
	}
	telemetry := &TaskAttemptTelemetry{}
	phaseStart := len(report.Phases) - 100
	if phaseStart < 0 {
		phaseStart = 0
	}
	for _, phase := range report.Phases[phaseStart:] {
		if phase.Component == "" || phase.Action == "" {
			continue
		}
		telemetry.Phases = append(telemetry.Phases, TaskAttemptPhase{
			PhaseOrder: phase.PhaseOrder, Component: phase.Component, Action: phase.Action,
			DurationMS: valueOrZero(rawInt(phase.DurationMS)), Status: phase.Status, ErrorCode: phase.ErrorCode,
			ErrorMessage: phase.ErrorMessage, StartedAt: phase.StartedAt, CompletedAt: phase.CompletedAt,
		})
	}
	if seconds := rawFloat(report.ExecutionMetrics["wallClockSeconds"]); seconds != nil {
		ms := *seconds * 1000
		telemetry.WallClockMS = &ms
	}
	for _, phase := range report.Waterfall {
		if phase.Name == "" {
			continue
		}
		telemetry.Waterfall = append(telemetry.Waterfall, TaskAttemptWaterfallPhase{
			Name: phase.Name, DurationMS: rawInt(phase.DurationMS),
			StartedAt: phase.StartedAt, CompletedAt: phase.CompletedAt,
		})
	}
	if len(report.AssetPreparation) > 0 {
		p := report.AssetPreparation
		cacheHits := rawInt(p["cacheHits"])
		if cacheHits == nil {
			cacheHits = rawInt(report.ExecutionMetrics["assetCacheHitCount"])
		}
		cacheMisses := rawInt(p["cacheMisses"])
		if cacheMisses == nil {
			cacheMisses = rawInt(report.ExecutionMetrics["assetCacheMissCount"])
		}
		telemetry.AssetPreparation = &TaskAttemptAssetPreparation{
			AssetsRequired:       rawInt(p["assetsRequired"]),
			AssetsUnique:         rawInt(p["assetsUnique"]),
			CacheHits:            cacheHits,
			CacheMisses:          cacheMisses,
			ReadyBeforeAttempt:   rawInt(p["readyBeforeAttempt"]),
			DownloadedDuringRun:  rawInt(p["downloadedDuringAttempt"]),
			CacheLookupMS:        rawInt(p["cacheLookupMs"]),
			DownloadWallMS:       rawInt(p["downloadWallMs"]),
			DownloadWorkMS:       rawInt(p["downloadWorkMs"]),
			HashVerifyMS:         rawInt(p["hashVerifyMs"]),
			MaterializeLocalMS:   rawInt(p["materializeLocalMs"]),
			CacheHitBytes:        rawInt(p["cacheHitBytes"]),
			CacheMissBytes:       rawInt(p["cacheMissBytes"]),
			RuntimeDownloads:     rawInt(p["runtimeDownloads"]),
			RuntimeDownloadBytes: rawInt(p["runtimeDownloadBytes"]),
			RequiredAssetBytes:   rawInt(p["requiredAssetBytes"]),
		}
	}
	if telemetry.Waterfall == nil && telemetry.AssetPreparation == nil && telemetry.WallClockMS == nil && telemetry.Phases == nil {
		return nil
	}
	return telemetry
}

func rawFloat(raw json.RawMessage) *float64 {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var value float64
	if err := json.Unmarshal(raw, &value); err == nil {
		return &value
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return nil
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return nil
	}
	return &value
}

func rawInt(raw json.RawMessage) *int64 {
	value := rawFloat(raw)
	if value == nil {
		return nil
	}
	integer := int64(*value)
	return &integer
}

func valueOrZero(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}
