package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/completion"
	"velox-server/internal/config"
	"velox-server/internal/deliveries"
	"velox-server/internal/outbox"
	"velox-server/internal/repository"
	"velox-server/internal/store"
	"velox-server/internal/store/completionstore"
)

type existingCommitOptions struct {
	JobID            string
	TaskID           string
	AttemptID        string
	CommitID         string
	DBPath           string
	ExpectedRevision int
	RequestID        string
	Reason           string
	HMACKey          []byte
}

func parseExistingCommitOptions(args []string) (*existingCommitOptions, error) {
	fs := flag.NewFlagSet("recover-output commit-existing", flag.ContinueOnError)
	opts := &existingCommitOptions{}
	fs.StringVar(&opts.JobID, "job-id", "", "canonical job_id")
	fs.StringVar(&opts.TaskID, "task-id", "", "canonical assembly task_id")
	fs.StringVar(&opts.AttemptID, "attempt-id", "", "canonical failed attempt_id")
	fs.StringVar(&opts.CommitID, "commit-id", "", "existing declared commit_id")
	fs.StringVar(&opts.DBPath, "db", "", "Master SQLite database path")
	fs.IntVar(&opts.ExpectedRevision, "expected-revision", -1, "job revision observed by the operator")
	fs.StringVar(&opts.RequestID, "request-id", "", "unique administrative recovery request ID")
	fs.StringVar(&opts.Reason, "reason", "", "operator recovery reason")
	hmacHex := fs.String("hmac-key", "", "Master VELOX_COMMIT_HMAC_KEY in hex; defaults to environment")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	missing := make([]string, 0, 8)
	for name, value := range map[string]string{
		"--job-id": opts.JobID, "--task-id": opts.TaskID, "--attempt-id": opts.AttemptID,
		"--commit-id": opts.CommitID, "--db": opts.DBPath, "--request-id": opts.RequestID, "--reason": opts.Reason,
	} {
		if strings.TrimSpace(value) == "" {
			missing = append(missing, name)
		}
	}
	if opts.ExpectedRevision < 0 {
		missing = append(missing, "--expected-revision")
	}
	if len(missing) != 0 {
		return nil, fmt.Errorf("required flags missing: %s", strings.Join(missing, ", "))
	}
	if *hmacHex == "" {
		*hmacHex = strings.TrimSpace(config.Getenv("VELOX_COMMIT_HMAC_KEY"))
	}
	key, err := hex.DecodeString(*hmacHex)
	if err != nil || len(key) < 32 {
		return nil, fmt.Errorf("Master commit HMAC key must be hex encoding of at least 32 bytes")
	}
	opts.HMACKey = key
	return opts, nil
}

type existingCommitSnapshot struct {
	JobStatus, TaskStatus, ExecutorID, TaskAttemptID, AttemptStatus string
	CommitStatus, WorkerID, LeaseID                                 string
	JobRevision, TaskRevision, Required, Ready                      int
}

func recoverExistingCommit(ctx context.Context, opts *existingCommitOptions) error {
	sqliteStore, err := store.NewSQLiteStore(opts.DBPath)
	if err != nil {
		return fmt.Errorf("open Master SQLite: %w", err)
	}
	defer sqliteStore.Close()
	db := sqliteStore.DB()

	var snapshot existingCommitSnapshot
	err = db.QueryRowContext(ctx, `
		SELECT j.status,j.revision,t.status,t.executor_id,COALESCE(t.attempt_id,''),
		       ta.status,ac.status,ac.worker_id,ac.lease_id,t.revision,
		       ac.required_output_count,ac.ready_output_count
		  FROM jobs j
	  JOIN tasks t ON t.job_id=j.job_id
	  JOIN task_attempts ta ON ta.id=? AND ta.task_id=t.task_id
	  JOIN attempt_commits ac ON ac.commit_id=? AND ac.job_id=j.job_id
	       AND ac.task_id=t.task_id AND ac.attempt_id=ta.id
		 WHERE j.job_id=? AND t.task_id=?`,
		opts.AttemptID, opts.CommitID, opts.JobID, opts.TaskID,
	).Scan(&snapshot.JobStatus, &snapshot.JobRevision, &snapshot.TaskStatus, &snapshot.ExecutorID,
		&snapshot.TaskAttemptID, &snapshot.AttemptStatus, &snapshot.CommitStatus, &snapshot.WorkerID,
		&snapshot.LeaseID, &snapshot.TaskRevision, &snapshot.Required, &snapshot.Ready)
	if err != nil {
		return fmt.Errorf("read commit recovery evidence: %w", err)
	}
	failedState := snapshot.JobStatus == "FAILED" && snapshot.JobRevision == opts.ExpectedRevision && snapshot.TaskStatus == "FAILED" && snapshot.AttemptStatus == "FAILED" && snapshot.CommitStatus == "DECLARED"
	committedReplay := (snapshot.JobStatus == "DELIVERING" || snapshot.JobStatus == "SUCCEEDED") && snapshot.JobRevision >= opts.ExpectedRevision && snapshot.TaskStatus == "SUCCEEDED" && snapshot.AttemptStatus == "SUCCEEDED" && snapshot.CommitStatus == "COMMITTED"
	if !failedState && !committedReplay {
		return fmt.Errorf("job/commit state is neither the expected failed state nor an idempotent committed replay: job=%s revision=%d task=%s attempt=%s commit=%s", snapshot.JobStatus, snapshot.JobRevision, snapshot.TaskStatus, snapshot.AttemptStatus, snapshot.CommitStatus)
	}
	if snapshot.ExecutorID != "video.assemble.copy.v1" || snapshot.TaskAttemptID != opts.AttemptID {
		return fmt.Errorf("task/attempt does not match the final assembly recovery target: task=%s attempt=%s executor=%s", snapshot.TaskStatus, snapshot.AttemptStatus, snapshot.ExecutorID)
	}
	if snapshot.Required <= 0 || snapshot.Ready != snapshot.Required {
		return fmt.Errorf("existing output commit is not complete: status=%s ready=%d required=%d", snapshot.CommitStatus, snapshot.Ready, snapshot.Required)
	}

	var active, unfinishedSiblings int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND status IN ('RUNNING','LEASED')`, opts.JobID).Scan(&active); err != nil {
		return fmt.Errorf("count active tasks: %w", err)
	}
	if active != 0 {
		return fmt.Errorf("job has %d active tasks", active)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND task_id<>? AND status<>'SUCCEEDED'`, opts.JobID, opts.TaskID).Scan(&unfinishedSiblings); err != nil {
		return fmt.Errorf("count unfinished sibling tasks: %w", err)
	}
	if unfinishedSiblings != 0 {
		return fmt.Errorf("job has %d unfinished sibling tasks", unfinishedSiblings)
	}

	var declarations, verified int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*),SUM(CASE WHEN
		       d.artifact_id IS NOT NULL AND d.upload_id IS NOT NULL
		   AND a.job_id=? AND a.status='READY' AND COALESCE(a.verified_at,'')<>''
		   AND length(COALESCE(a.sha256,''))=64 AND COALESCE(a.sha256,'') NOT GLOB '*[^0-9a-f]*'
		   AND lower(d.expected_sha256)=lower(a.sha256)
		   AND d.expected_size_bytes=a.size_bytes AND a.size_bytes>0
		   AND COALESCE(a.storage_key,'')<>''
		   AND u.status='COMPLETED' AND lower(COALESCE(u.received_sha256,''))=lower(a.sha256)
		   AND COALESCE(u.received_size_bytes,-1)=a.size_bytes
		   AND u.artifact_id=a.id AND u.job_id=? AND u.worker_id=? AND u.lease_id=?
		   THEN 1 ELSE 0 END)
		  FROM task_output_declarations d
		  LEFT JOIN artifacts a ON a.id=d.artifact_id
		  LEFT JOIN artifact_uploads u ON u.upload_id=d.upload_id
		 WHERE d.commit_id=? AND d.task_id=? AND d.attempt_id=?`,
		opts.JobID, opts.JobID, snapshot.WorkerID, snapshot.LeaseID, opts.CommitID, opts.TaskID, opts.AttemptID,
	).Scan(&declarations, &verified); err != nil {
		return fmt.Errorf("verify declared artifact bytes: %w", err)
	}
	if declarations != snapshot.Required || verified != snapshot.Required {
		return fmt.Errorf("artifact evidence incomplete: declarations=%d verified=%d required=%d", declarations, verified, snapshot.Required)
	}

	completionRepo := completionstore.NewSQLiteCompletionStore(db, deliveries.NewSQLiteDeliveryPlanResolver(db))
	coord, err := completion.NewCoordinator(completion.CoordinatorConfig{Store: completionRepo, HMACKey: opts.HMACKey})
	if err != nil {
		return fmt.Errorf("construct completion coordinator: %w", err)
	}
	result, err := coord.CommitAttempt(ctx, opts.CommitID)
	if err != nil {
		return fmt.Errorf("commit the verified existing output: %w", err)
	}

	// Retain the operator request and result in the canonical completion audit
	// stream. The event ID makes a rerun with the same request ID idempotent.
	auditKey := sha256.Sum256([]byte(opts.RequestID))
	auditPayload, err := json.Marshal(map[string]string{
		"request_id": opts.RequestID, "reason": opts.Reason, "job_id": opts.JobID,
		"task_id": opts.TaskID, "attempt_id": opts.AttemptID, "commit_id": opts.CommitID,
		"worker_id": snapshot.WorkerID, "result_task_status": result.TaskStatus, "result_job_status": result.JobStatus,
	})
	if err != nil {
		return fmt.Errorf("encode recovery audit: %w", err)
	}
	eventID := "admin_commit_recovery_" + hex.EncodeToString(auditKey[:16])
	var auditExists int
	auditErr := db.QueryRowContext(ctx, `SELECT 1 FROM outbox_events WHERE event_id=?`, eventID).Scan(&auditExists)
	if errors.Is(auditErr, sql.ErrNoRows) {
		if err := completionRepo.Run(ctx, func(tx repository.CompletionTx) error {
			return tx.InsertCompletionAudit(ctx, eventID, "job", opts.JobID, string(outbox.EventCompletionCommitted), string(auditPayload), time.Now().UTC().Format(time.RFC3339Nano))
		}); err != nil {
			return fmt.Errorf("write recovery audit: %w", err)
		}
	} else if auditErr != nil {
		return fmt.Errorf("check recovery audit: %w", auditErr)
	}
	fmt.Printf("request_id=%s reason=%q job_id=%s commit_id=%s task_status=%s job_status=%s verified_outputs=%d\n",
		opts.RequestID, opts.Reason, result.JobID, result.CommitID, result.TaskStatus, result.JobStatus, verified)
	return nil
}
