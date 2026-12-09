package contract

// Task placement pin wire keys. The pin is an operator/runtime constraint
// stored on the task spec payload and enforced by the placement matcher.
const (
	// PlacementPinWorkerIDPayloadKey pins a task to one worker_id.
	PlacementPinWorkerIDPayloadKey = "_placement_pin_worker_id"
	// PlacementPinOriginPayloadKey distinguishes an operator pin from a
	// pin the Master derived from the job's PREPARE execution.
	PlacementPinOriginPayloadKey = "_placement_pin_origin"
	// PlacementPinOriginPrepareFinalize marks an automatic pin created after
	// the PREPARE stage so FINALIZE lands on the worker that already holds the
	// certified sources in its local CAS. Unlike an operator pin it may be
	// relaxed when that worker is no longer able to execute the task.
	PlacementPinOriginPrepareFinalize = "prepare_finalize"
)

// IsAutomaticPlacementPinOrigin reports whether the origin value denotes a
// Master-derived (non-operator) pin that may fail open.
func IsAutomaticPlacementPinOrigin(origin string) bool {
	return origin == PlacementPinOriginPrepareFinalize
}
