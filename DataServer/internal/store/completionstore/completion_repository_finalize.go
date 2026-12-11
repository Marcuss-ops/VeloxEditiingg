package completionstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/deliverycontract"
	"velox-server/internal/deliverystore"
	"velox-server/internal/jobs"
	"velox-server/internal/outbox"
	"velox-server/internal/repository"
	"velox-shared/contract"
	"velox-shared/contract/deliveryplan"
)

func (r *sqliteCompletionTx) MarkCompletionCommitted(ctx context.Context, commitID, now string) error {
	res, err := r.tx.ExecContext(ctx, `UPDATE attempt_commits SET status='COMMITTED',committed_at=?,updated_at=? WHERE commit_id=? AND status IN ('DECLARED','UPLOADING','RECEIVED','VERIFYING')`, now, now, commitID)
	if err != nil {
		return fmt.Errorf("store: mark completion committed: %w", err)
	}
	if n, rowsErr := res.RowsAffected(); rowsErr != nil {
		return fmt.Errorf("store: mark completion committed rows: %w", rowsErr)
	} else if n != 1 {
		return fmt.Errorf("%w: commit=%s committed rows=%d", ErrCompletionTransitionConflict, commitID, n)
	}
	return nil
}

// CommitPreparedWindow closes an internal preparation task through the same
// completion transaction used by published outputs. The worker's asset ID is
// accepted only when the canonical prepared-window source reference resolves
// to a READY, verified blob carrying the same media certificate.
func (r *sqliteCompletionTx) CommitPreparedWindow(ctx context.Context, p repository.PreparedWindowCommitParams) (string, error) {
	f, jobID, identity, assetID, sha256, extradataSHA256, tokenHash, sizeBytes, now := p.Fence, p.JobID, p.Identity, p.AssetID, p.SHA256, p.ExtradataSHA256, p.TokenHash, p.SizeBytes, p.Now
	commitID := "prepared_" + f.TaskID + "_" + f.AttemptID
	var priorStatus, priorWorker, priorLease string
	var priorRevision int
	if err := r.tx.QueryRowContext(ctx, `SELECT status,worker_id,lease_id,task_revision FROM attempt_commits WHERE commit_id=?`, commitID).Scan(&priorStatus, &priorWorker, &priorLease, &priorRevision); err == nil {
		if priorStatus == "COMMITTED" && priorWorker == f.WorkerID && priorLease == f.LeaseID && (priorRevision == f.Revision || priorRevision+1 == f.Revision) {
			return commitID, nil
		}
		return "", fmt.Errorf("%w: prior prepared-window commit fence/status mismatch", ErrCompletionTransitionConflict)
	} else if err != sql.ErrNoRows {
		return "", err
	}
	var taskExecutor, taskJob, taskAttempt, taskWorker, taskLease, taskStatus string
	var taskRevision, terminalPending int
	err := r.tx.QueryRowContext(ctx, `SELECT executor_id,job_id,COALESCE(attempt_id,''),COALESCE(worker_id,''),COALESCE(lease_id,''),status,revision,COALESCE(winning_attempt_terminal_pending,0) FROM tasks WHERE task_id=?`, f.TaskID).Scan(&taskExecutor, &taskJob, &taskAttempt, &taskWorker, &taskLease, &taskStatus, &taskRevision, &terminalPending)
	if err != nil {
		return "", fmt.Errorf("store: prepared-window task lookup: %w", err)
	}
	if taskExecutor != "video.prepare.window.v1" || taskJob != jobID || taskAttempt != f.AttemptID || taskWorker != f.WorkerID || taskLease != f.LeaseID || taskRevision != f.Revision || (taskStatus != "RUNNING" && taskStatus != "FAILED") || terminalPending != 1 {
		return "", fmt.Errorf("%w: prepared-window task fence or executor mismatch", ErrCompletionTransitionConflict)
	}
	var specJSON string
	if err := r.tx.QueryRowContext(ctx, `SELECT COALESCE(payload_json,'{}') FROM task_specs WHERE task_id=?`, f.TaskID).Scan(&specJSON); err != nil {
		return "", fmt.Errorf("store: prepared-window canonical task spec: %w", err)
	}
	var canonicalSpec struct {
		Request contract.VideoPrepareWindowV1 `json:"video_prepare_window"`
	}
	if err := json.Unmarshal([]byte(specJSON), &canonicalSpec); err != nil {
		return "", fmt.Errorf("store: decode prepared-window task spec: %w", err)
	}
	var attemptStatus string
	if err := r.tx.QueryRowContext(ctx, `SELECT status FROM task_attempts WHERE id=? AND task_id=? AND worker_id=? AND lease_id=?`, f.AttemptID, f.TaskID, f.WorkerID, f.LeaseID).Scan(&attemptStatus); err != nil {
		return "", fmt.Errorf("store: prepared-window attempt lookup: %w", err)
	}
	if attemptStatus != "SUCCEEDED" {
		return "", fmt.Errorf("%w: prepared-window attempt status=%s", ErrCompletionTransitionConflict, attemptStatus)
	}
	var registeredSHA, storageKey, status, verifiedAt, metadata string
	var registeredSize int64
	// The certificate belongs to this prepared-window source reference, not
	// necessarily to the content-addressed asset row. A byte-identical asset
	// may have been registered earlier by another producer and then reused
	// here; asset_sources retains the certificate for this exact identity.
	err = r.tx.QueryRowContext(ctx, `SELECT a.sha256,a.size_bytes,a.status,a.storage_key,COALESCE(a.verified_at,''),COALESCE(s.metadata_json,'') FROM assets a JOIN asset_sources s ON s.asset_id=a.asset_id WHERE a.asset_id=? AND s.source_reference=?`, assetID, "prepared-window:"+identity).Scan(&registeredSHA, &registeredSize, &status, &storageKey, &verifiedAt, &metadata)
	if err != nil {
		return "", fmt.Errorf("store: prepared-window registry lookup: %w", err)
	}
	var metadataEnvelope struct {
		Window contract.VideoPrepareWindowCertificateV1 `json:"window_certificate"`
	}
	if err := json.Unmarshal([]byte(metadata), &metadataEnvelope); err != nil {
		return "", fmt.Errorf("store: decode registered prepared-window certificate: %w", err)
	}
	// New content-addressed rows wrap the certificate in the asset metadata
	// envelope. Deduplicated rows retain the certificate directly on the
	// source row, matching the metadata written by registerPreparedVideoFile.
	if metadataEnvelope.Window.OutputSHA256 == "" {
		if err := json.Unmarshal([]byte(metadata), &metadataEnvelope.Window); err != nil {
			return "", fmt.Errorf("store: decode source prepared-window certificate: %w", err)
		}
	}
	if canonicalSpec.Request.SourceIdentityDiscovery {
		canonicalSpec.Request.Source.SHA256 = metadataEnvelope.Window.SourceSHA256
		canonicalSpec.Request.SourceIdentityDiscovery = false
	}
	canonicalIdentity, err := contract.VideoPrepareWindowCacheIdentity(canonicalSpec.Request)
	if err != nil || canonicalIdentity != identity {
		return "", fmt.Errorf("%w: prepared-window identity does not match immutable task spec", ErrCompletionTransitionConflict)
	}
	if status != "READY" || registeredSHA != sha256 || registeredSize != sizeBytes || sizeBytes <= 0 || storageKey == "" || verifiedAt == "" || len(identity) != 64 || len(sha256) != 64 || len(extradataSHA256) != 64 {
		return "", fmt.Errorf("%w: prepared-window asset evidence mismatch", ErrCompletionTransitionConflict)
	}
	if metadataEnvelope.Window.OutputSHA256 != sha256 || metadataEnvelope.Window.OutputSizeBytes != sizeBytes {
		return "", fmt.Errorf("%w: registered certificate does not match the blob", ErrCompletionTransitionConflict)
	}
	certificateExtradata := strings.ToLower(metadataEnvelope.Window.OutputEvidence.ExtradataSHA256)
	if certificateExtradata != extradataSHA256 {
		return "", fmt.Errorf("%w: prepared-window extradata certificate mismatch", ErrCompletionTransitionConflict)
	}
	if p.SourceCertificateJSON != "" {
		var sourceCertificate contract.VideoSourceCertificateV1
		if err := json.Unmarshal([]byte(p.SourceCertificateJSON), &sourceCertificate); err != nil {
			return "", fmt.Errorf("store: decode source certificate: %w", err)
		}
		if err := sourceCertificate.Validate(); err != nil || sourceCertificate.SHA256 != canonicalSpec.Request.Source.SHA256 || sourceCertificate.SizeBytes != canonicalSpec.Request.Source.SizeBytes || sourceCertificate.ProfileID != canonicalSpec.Request.OutputProfileID || sourceCertificate.PreparationRevision != canonicalSpec.Request.OutputProfileRevision {
			return "", fmt.Errorf("%w: source certificate does not match fenced preparation request", ErrCompletionTransitionConflict)
		}
		if err := r.persistVideoSourceCertificate(ctx, sourceCertificate, now); err != nil {
			return "", err
		}
	}
	if _, err := r.tx.ExecContext(ctx, `INSERT OR IGNORE INTO attempt_commits (commit_id,task_id,attempt_id,job_id,worker_id,lease_id,task_revision,status,required_output_count,ready_output_count,commit_token_hash,commit_deadline_at,last_progress_at,created_at,updated_at) VALUES (?,?,?,?,?,?,?,'VERIFYING',0,0,?,?,?,?,?)`, commitID, f.TaskID, f.AttemptID, jobID, f.WorkerID, f.LeaseID, f.Revision, tokenHash, now, now, now, now, now); err != nil {
		return "", fmt.Errorf("store: prepared-window commit record: %w", err)
	}
	if err := r.MarkCompletionCommitted(ctx, commitID, now); err != nil {
		return "", err
	}
	if err := r.MarkCompletionTaskSucceeded(ctx, f.TaskID, f.AttemptID, f.WorkerID, f.LeaseID, now); err != nil {
		return "", err
	}
	if err := r.InsertCompletionAudit(ctx, "ce_"+commitID, "task", f.TaskID, string(outbox.EventCompletionCommitted), `{"kind":"prepared_window","commit_id":"`+commitID+`","attempt_id":"`+f.AttemptID+`","job_id":"`+jobID+`"}`, now); err != nil {
		return "", err
	}
	return commitID, nil
}

func (r *sqliteCompletionTx) persistVideoSourceCertificate(ctx context.Context, source contract.VideoSourceCertificateV1, now string) error {
	reference := "certified-video-source:" + source.SHA256 + ":" + source.PreparationRevision
	var existing string
	err := r.tx.QueryRowContext(ctx, `SELECT certificate_json FROM video_source_certificates WHERE source_reference=?`, reference).Scan(&existing)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("store: read source certificate in completion transaction: %w", err)
	}
	notFound := errors.Is(err, sql.ErrNoRows)
	encoded, err := json.Marshal(source)
	if err != nil {
		return err
	}
	if notFound {
		if _, err := r.tx.ExecContext(ctx, `INSERT INTO video_source_certificates (source_reference,source_sha256,source_size_bytes,profile_revision,certificate_json,created_at) VALUES (?,?,?,?,?,?)`, reference, source.SHA256, source.SizeBytes, source.PreparationRevision, string(encoded), now); err != nil {
			return fmt.Errorf("store: insert source certificate in completion transaction: %w", err)
		}
		return nil
	}
	var previous contract.VideoSourceCertificateV1
	if json.Unmarshal([]byte(existing), &previous) != nil || previous.Validate() != nil || !sameSourceCertificateFacts(previous, source) {
		return fmt.Errorf("%w: conflicting source certificate already registered", ErrCompletionTransitionConflict)
	}
	if previous.Chunks != nil {
		if source.Chunks != nil && !sameSourceChunks(previous.Chunks, source.Chunks) {
			return fmt.Errorf("%w: conflicting source block hashes already registered", ErrCompletionTransitionConflict)
		}
		return nil
	}
	if source.Chunks == nil {
		return nil
	}
	result, err := r.tx.ExecContext(ctx, `UPDATE video_source_certificates SET certificate_json=? WHERE source_reference=? AND certificate_json=?`, string(encoded), reference, existing)
	if err != nil {
		return fmt.Errorf("store: upgrade source certificate in completion transaction: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil || rows != 1 {
		return fmt.Errorf("%w: source certificate upgrade lost its compare-and-swap", ErrCompletionTransitionConflict)
	}
	return nil
}

func (r *sqliteCompletionTx) PersistVideoSourceCertificate(ctx context.Context, certificateJSON, now string) error {
	var source contract.VideoSourceCertificateV1
	if err := json.Unmarshal([]byte(certificateJSON), &source); err != nil {
		return fmt.Errorf("store: decode source certificate for persistence: %w", err)
	}
	if err := source.Validate(); err != nil {
		return fmt.Errorf("store: invalid source certificate for persistence: %w", err)
	}
	return r.persistVideoSourceCertificate(ctx, source, now)
}

func sameSourceCertificateFacts(left, right contract.VideoSourceCertificateV1) bool {
	left.Chunks = nil
	right.Chunks = nil
	a, errA := json.Marshal(left)
	b, errB := json.Marshal(right)
	return errA == nil && errB == nil && string(a) == string(b)
}

func sameSourceChunks(left, right *contract.VideoSourceChunksV1) bool {
	a, errA := json.Marshal(left)
	b, errB := json.Marshal(right)
	return errA == nil && errB == nil && string(a) == string(b)
}

func (r *sqliteCompletionTx) MarkCompletionTaskAttemptSucceeded(ctx context.Context, attemptID, workerID, leaseID, now string) error {
	// A valid completion commit may resurrect a FAILED attempt. The
	// attempt_commits row is created only by DeclareOutputs, which runs
	// strictly AFTER a successful render; a commit that reaches this point
	// has ready >= required and therefore proves the render + upload
	// succeeded. The worker's durable outbox can race a transient
	// upload/declare failure (e.g. master restart) as TaskResult "failed"
	// BEFORE the resume loop re-drives the commit — that false FAILED must
	// not block the commit. CANCELLED and TIMED_OUT stay terminal
	// (operator/master decisions, never resurrected); SUCCEEDED is the
	// idempotent-replay no-op. error_code/error_message are cleared so a
	// resurrected attempt never carries a stale failure reason.
	res, err := r.tx.ExecContext(ctx, `UPDATE task_attempts SET status='SUCCEEDED',completed_at=COALESCE(completed_at,?),report_version=report_version+1,updated_at=?,error_code='',error_message='' WHERE id=? AND worker_id=? AND lease_id=? AND status NOT IN ('SUCCEEDED','CANCELLED','TIMED_OUT')`, now, now, attemptID, workerID, leaseID)
	if err != nil {
		return fmt.Errorf("store: mark completion attempt succeeded: %w", err)
	}
	if n, rowsErr := res.RowsAffected(); rowsErr != nil {
		return fmt.Errorf("store: mark completion attempt succeeded rows: %w", rowsErr)
	} else if n != 1 {
		return fmt.Errorf("%w: attempt=%s succeeded rows=%d", ErrCompletionTransitionConflict, attemptID, n)
	}
	return nil
}

func (r *sqliteCompletionTx) MarkCompletionTaskSucceeded(ctx context.Context, taskID, attemptID, workerID, leaseID, now string) error {
	// FAILED is allowed alongside RUNNING/LEASED: the same resume-loop race
	// that can leave the attempt FAILED also left the task FAILED (the
	// ingest's task CAS does not clear attempt_id/worker_id/lease_id, so the
	// fence still matches). The valid commit resurrects the task together
	// with its attempt in one transaction.
	res, err := r.tx.ExecContext(ctx, `UPDATE tasks SET status='SUCCEEDED',completed_at=?,updated_at=?,winning_attempt_id=?,winning_attempt_committed_at=?,winning_attempt_terminal_pending=0,revision=revision+1 WHERE task_id=? AND attempt_id=? AND worker_id=? AND lease_id=? AND status IN ('RUNNING','LEASED','FAILED')`, now, now, attemptID, now, taskID, attemptID, workerID, leaseID)
	if err != nil {
		return fmt.Errorf("store: mark completion task succeeded: %w", err)
	}
	if n, rowsErr := res.RowsAffected(); rowsErr != nil {
		return fmt.Errorf("store: mark completion task succeeded rows: %w", rowsErr)
	} else if n != 1 {
		return fmt.Errorf("%w: task=%s succeeded rows=%d", ErrCompletionTransitionConflict, taskID, n)
	}
	return nil
}

func (r *sqliteCompletionTx) MarkCompletionJobSucceededIfTasksDone(ctx context.Context, jobID, now string) error {
	// Task commits are independent in a DAG. A successful child must commit
	// even while siblings (or its parent assembly task) are still pending.
	// The job finalizer is only eligible once every task is terminal-success;
	// returning nil here keeps the per-task completion transaction intact and
	// lets the final successful task perform the job-level promotion below.
	var outstanding int
	if err := r.tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM tasks WHERE job_id=? AND status!='SUCCEEDED'`, jobID).Scan(&outstanding); err != nil {
		return fmt.Errorf("store: count incomplete completion tasks: %w", err)
	}
	if outstanding != 0 {
		return nil
	}
	// The persisted request contract is authoritative. render_only=true is
	// the only explicit no-artifact path; every other job must already be at
	// AWAITING_ARTIFACT and must prove at least one durable READY artifact.
	var status, requestJSON string
	if err := r.tx.QueryRowContext(ctx,
		`SELECT COALESCE(status,''), COALESCE(request_json,'{}') FROM jobs WHERE job_id=?`, jobID).
		Scan(&status, &requestJSON); err != nil {
		return fmt.Errorf("store: read completion job contract: %w", err)
	}
	if status == "SUCCEEDED" {
		// Completion retries are idempotent after the original terminal
		// writer committed. Do not turn a harmless replay into a conflict.
		return nil
	}
	if strings.TrimSpace(requestJSON) == "" {
		requestJSON = `{}`
	}
	renderOnly, err := deliveryplan.IsRenderOnlyJSON([]byte(requestJSON))
	if err != nil {
		return fmt.Errorf("%w: invalid request_json for job %s: %w", ErrCompletionTransitionConflict, jobID, err)
	}
	artifactContract := !renderOnly
	// An artifact-contract job may reach the commit while still RUNNING: in
	// the completion-protocol flow the worker publishes its outputs (declare
	// → upload → complete) BEFORE the TaskResult whose ingest would normally
	// roll the job RUNNING→AWAITING_ARTIFACT. The commit therefore performs
	// that promotion itself (see below) inside the SAME transaction that
	// writes SUCCEEDED — the intermediate state is never skipped, but it is
	// finalizer-owned in this flow instead of ingest-owned. A job in any
	// other state (PENDING/LEASED/CANCELLED) is still rejected; FAILED is
	// admitted (see the gate below) so a false "failed" TaskResult raced
	// ahead of the resume-loop commit cannot strand a valid commit.
	if artifactContract && status != "AWAITING_ARTIFACT" && status != "RUNNING" && status != "FAILED" {
		return fmt.Errorf("%w: completion job %s must be AWAITING_ARTIFACT (or RUNNING, or FAILED) before SUCCEEDED (status=%s)", ErrCompletionTransitionConflict, jobID, status)
	}
	if !artifactContract && status != "RUNNING" && status != "AWAITING_ARTIFACT" && status != "FAILED" {
		return fmt.Errorf("%w: render-only job %s cannot complete from status=%s", ErrCompletionTransitionConflict, jobID, status)
	}

	// A READY row is not sufficient by itself: it must carry a verified
	// timestamp, a canonical lowercase 64-hex SHA-256, and durable storage.
	// For artifact jobs, require at least one such row and reject every
	// declared/associated artifact that is not equally publishable.
	artifactGate := "1=1"
	if artifactContract {
		artifactGate = `
			-- Every artifact-bound completion must have a durable commit
			-- contract for a successful attempt; stale declarations from an
			-- earlier failed attempt must not poison a verified retry.
			EXISTS (
				SELECT 1 FROM attempt_commits ac
				JOIN task_attempts ta ON ta.id=ac.attempt_id AND ta.task_id=ac.task_id
				WHERE ac.job_id=? AND ac.required_output_count>0 AND ta.status='SUCCEEDED'
			)
			AND NOT EXISTS (
				SELECT 1 FROM attempt_commits ac
				JOIN task_attempts ta ON ta.id=ac.attempt_id AND ta.task_id=ac.task_id
				WHERE ac.job_id=? AND ac.required_output_count>0 AND ta.status='SUCCEEDED'
				  AND (
					ac.required_output_count <> (
						SELECT COUNT(*) FROM task_output_declarations d
						WHERE d.commit_id=ac.commit_id
					)
					OR EXISTS (
						SELECT 1
						FROM task_output_declarations d
						LEFT JOIN artifacts a ON a.id=d.artifact_id
						LEFT JOIN artifact_uploads u ON u.upload_id=d.upload_id
						WHERE d.commit_id=ac.commit_id
						  AND (
							d.artifact_id IS NULL
							OR a.job_id<>ac.job_id
							OR a.status!='READY'
							OR COALESCE(a.verified_at,'')=''
							OR length(COALESCE(a.sha256,''))<>64
							OR COALESCE(a.sha256,'') GLOB '*[^0-9a-f]*'
							OR (COALESCE(a.storage_key,'')='' AND COALESCE(a.local_path,'')='')
							OR lower(COALESCE(d.expected_sha256,''))<>lower(COALESCE(a.sha256,''))
							OR lower(COALESCE(u.received_sha256,''))<>lower(COALESCE(a.sha256,''))
							OR COALESCE(u.received_size_bytes,-1)<>COALESCE(a.size_bytes,-2)
							OR d.expected_size_bytes<>COALESCE(a.size_bytes,-1)
						  )
					)
				  )
			)
			AND NOT EXISTS (
				SELECT 1 FROM attempt_commits ac
				JOIN task_attempts ta ON ta.id=ac.attempt_id AND ta.task_id=ac.task_id
				WHERE ac.job_id=? AND ac.required_output_count>ac.ready_output_count AND ta.status='SUCCEEDED'
			)`
	}

	// Finalizer-owned RUNNING→AWAITING_ARTIFACT promotion (see contract gate
	// above). Gated on every sibling task being SUCCEEDED plus the same
	// artifact contract, so a job whose artifact set is missing/invalid is
	// NOT promoted — it stays RUNNING and the commit fails closed.
	if artifactContract && status == "RUNNING" {
		// Six placeholders: updated_at, job_id, tasks.job_id, plus the
		// three attempt_commits gates inside artifactGate (all jobID).
		promoteArgs := []interface{}{now, jobID, jobID, jobID, jobID, jobID}
		res, promoteErr := r.tx.ExecContext(ctx, `
			UPDATE jobs
			SET status='AWAITING_ARTIFACT', updated_at=?, revision=revision+1
			WHERE job_id=?
			  AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.job_id=? AND t.status!='SUCCEEDED')
			  AND `+artifactGate+`
			  AND status='RUNNING'`, promoteArgs...)
		if promoteErr != nil {
			return fmt.Errorf("store: promote completion job RUNNING→AWAITING_ARTIFACT: %w", promoteErr)
		}
		if n, rowsErr := res.RowsAffected(); rowsErr != nil {
			return fmt.Errorf("store: promote completion job rows affected: %w", rowsErr)
		} else if n != 1 {
			return fmt.Errorf("%w: completion job %s did not satisfy artifact/status gate for AWAITING_ARTIFACT promotion (status=%s)", ErrCompletionTransitionConflict, jobID, status)
		}
		status = "AWAITING_ARTIFACT"
	}

	var pendingDeliveries int
	if err := r.tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_deliveries WHERE artifact_id IN (SELECT id FROM artifacts WHERE job_id=?) AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED')`, jobID).Scan(&pendingDeliveries); err != nil {
		return fmt.Errorf("store: count completion deliveries: %w", err)
	}
	nextStatus := jobs.FinalizationTargetStatus(pendingDeliveries > 0)
	query := `
		UPDATE jobs
		SET status='SUCCEEDED', completed_at=?, updated_at=?, revision=revision+1
		WHERE job_id=?
		  AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.job_id=? AND t.status!='SUCCEEDED')
		  AND ` + artifactGate + `
		  AND status=?`
	args := []interface{}{now, now, jobID, jobID}
	if nextStatus == jobs.StatusDelivering {
		query = `
			UPDATE jobs
			SET status='DELIVERING', updated_at=?, revision=revision+1
			WHERE job_id=?
			  AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.job_id=? AND t.status!='SUCCEEDED')
			  AND ` + artifactGate + `
			  AND status=?`
		args = []interface{}{now, jobID, jobID}
	}
	if artifactContract {
		args = append(args, jobID, jobID, jobID)
	}
	args = append(args, status)
	res, err := r.tx.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("store: mark completion job succeeded: %w", err)
	}
	if n, rowsErr := res.RowsAffected(); rowsErr != nil {
		return fmt.Errorf("store: mark completion job succeeded rows affected: %w", rowsErr)
	} else if n != 1 {
		return fmt.Errorf("%w: completion job %s did not satisfy artifact/status gate (status=%s)", ErrCompletionTransitionConflict, jobID, status)
	}
	return nil
}

func (r *sqliteCompletionTx) InsertCompletionDeliveries(ctx context.Context, jobID, now string) error {
	if r.resolver == nil {
		return deliverycontract.ErrResolverNotConfigured
	}
	rows, err := r.tx.QueryContext(ctx, `
		SELECT a.id FROM artifacts a
		WHERE a.job_id=? AND a.status='READY'
		  AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.job_id=a.job_id AND t.status!='SUCCEEDED')
		ORDER BY a.id`, jobID)
	if err != nil {
		return fmt.Errorf("store: completion ready artifacts query: %w", err)
	}
	var artifactIDs []string
	for rows.Next() {
		var artifactID string
		if err := rows.Scan(&artifactID); err != nil {
			rows.Close()
			return fmt.Errorf("store: completion ready artifact scan: %w", err)
		}
		artifactIDs = append(artifactIDs, artifactID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("store: completion ready artifacts iterate: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: completion ready artifacts close: %w", err)
	}
	for _, artifactID := range artifactIDs {
		destinations, err := r.resolver.ResolveDestinationsTx(ctx, r.tx, jobID, artifactID)
		if errors.Is(err, deliverycontract.ErrNoExplicitPlan) {
			continue
		}
		if err != nil {
			return fmt.Errorf("store: completion delivery resolver: %w", err)
		}
		for _, destination := range destinations {
			deliveryKey := artifactID + "_" + destination.PublicationID + "_" + destination.DestinationID
			if err := deliverystore.InsertPendingJobDeliveryTx(ctx, r.tx, `jbd_comp_`+deliveryKey, artifactID, destination.PublicationID, destination.DestinationID, destination.MaxAttempts, now); err != nil {
				return fmt.Errorf("store: completion delivery insert: %w", err)
			}
		}
	}
	return nil
}

func (r *sqliteCompletionTx) InsertCompletionAudit(ctx context.Context, eventID, aggregateType, aggregateID, eventType, payloadJSON, now string) error {
	occurredAt, err := time.Parse(time.RFC3339Nano, now)
	if err != nil {
		return fmt.Errorf("store: completion audit timestamp: %w", err)
	}
	if err := outbox.InsertAuditTx(ctx, r.tx, eventID, outbox.InsertParams{
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		EventType:     eventType,
		Payload:       []byte(payloadJSON),
		AvailableAt:   occurredAt,
	}); err != nil {
		return fmt.Errorf("store: completion audit insert: %w", err)
	}
	return nil
}

func (r *sqliteCompletionTx) FindCompletionAttempt(ctx context.Context, commitID string) (*CompletionAttemptRow, error) {
	var x CompletionAttemptRow
	err := r.tx.QueryRowContext(ctx, `SELECT commit_id,task_id,attempt_id,job_id,worker_id,lease_id,status,required_output_count,ready_output_count,COALESCE(commit_deadline_at,'') FROM attempt_commits WHERE commit_id=?`, commitID).Scan(&x.CommitID, &x.TaskID, &x.AttemptID, &x.JobID, &x.WorkerID, &x.LeaseID, &x.Status, &x.RequiredOutputCount, &x.ReadyOutputCount, &x.CommitDeadlineAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: commit_id=%s", ErrCompletionAttemptNotFound, commitID)
	}
	if err != nil {
		return nil, fmt.Errorf("store: find completion attempt: %w", err)
	}
	return &x, nil
}

func (r *sqliteCompletionTx) GetCompletionResult(ctx context.Context, commitID string) (*CompletionCommitResult, error) {
	var out CompletionCommitResult
	var committed sql.NullString
	var task, job sql.NullString
	err := r.tx.QueryRowContext(ctx, `SELECT ac.commit_id,ac.task_id,ac.attempt_id,ac.job_id,COALESCE(t.status,''),COALESCE(j.status,''),ac.committed_at FROM attempt_commits ac LEFT JOIN tasks t ON t.task_id=ac.task_id LEFT JOIN jobs j ON j.job_id=ac.job_id WHERE ac.commit_id=?`, commitID).Scan(&out.CommitID, &out.TaskID, &out.AttemptID, &out.JobID, &task, &job, &committed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: commit_id=%s", ErrCompletionAttemptNotFound, commitID)
	}
	if err != nil {
		return nil, fmt.Errorf("store: completion result: %w", err)
	}
	out.TaskStatus = task.String
	out.JobStatus = job.String
	if committed.Valid && committed.String != "" {
		if t, e := time.Parse(time.RFC3339Nano, committed.String); e == nil {
			out.CommittedAt = &t
		}
	}
	rows, err := r.tx.QueryContext(ctx, `SELECT a.id FROM artifacts a JOIN task_output_declarations d ON d.artifact_id=a.id WHERE d.commit_id=? AND a.status='READY'`, commitID)
	if err != nil {
		return nil, fmt.Errorf("store: completion result artifacts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if e := rows.Scan(&id); e != nil {
			return nil, e
		}
		out.ArtifactIDs = append(out.ArtifactIDs, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &out, nil
}
