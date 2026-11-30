package deliveries

import (
	"reflect"
	"testing"

	"velox-server/internal/deliverystore"
	"velox-server/internal/store"
)

// Compile-time anchor: the production leaf must keep satisfying the
// consumer-owned seam. If this ever stops compiling, the composition root
// (bootstrap_modules.go) has drifted from the DeliveryStore contract.
var _ DeliveryStore = (*deliverystore.SQLiteDeliveryStore)(nil)
var _ deliveryWorkflowStore = (*store.SQLiteStore)(nil)

func TestDeliveryRunnerPersistencePortsAreContract(t *testing.T) {
	typ := reflect.TypeOf(DeliveryRunner{})

	// deliveryStore must remain the consumer-owned DeliveryStore interface.
	deliveryStoreField, ok := typ.FieldByName("deliveryStore")
	if !ok {
		t.Fatal("DeliveryRunner.deliveryStore field not found")
	}
	wantInterface := reflect.TypeOf((*DeliveryStore)(nil)).Elem()
	if deliveryStoreField.Type != wantInterface {
		t.Fatalf("DeliveryRunner.deliveryStore type = %v, want the consumer-owned DeliveryStore interface %v (not *store.SQLiteStore or *deliverystore.SQLiteDeliveryStore)", deliveryStoreField.Type, wantInterface)
	}

	// Publication and artifact operations have a separate workflow port.
	storeField, ok := typ.FieldByName("store")
	if !ok {
		t.Fatal("DeliveryRunner.store field not found")
	}
	wantWorkflow := reflect.TypeFor[deliveryWorkflowStore]()
	if storeField.Type != wantWorkflow {
		t.Fatalf("DeliveryRunner.store type = %v, want workflow port %v", storeField.Type, wantWorkflow)
	}
}
