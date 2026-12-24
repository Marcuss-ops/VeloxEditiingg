package renderfingerprint

import "testing"

func TestCanonicalSHA256IsStableAcrossSerialization(t *testing.T) {
	a := `{"plan_version":2,"timeline":{"clips":[1,2]},"assets":[{"id":"x","sha":"abc"}]}`
	b := "{\n  \"assets\": [ { \"sha\": \"abc\", \"id\": \"x\" } ],\n  \"timeline\": {\"clips\": [1, 2]},\n  \"plan_version\": 2\n}\n"
	ha, err := CanonicalSHA256(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := CanonicalSHA256(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha != hb {
		t.Fatalf("canonical hash drifted across serialization: %s vs %s", ha, hb)
	}
	hc, err := CanonicalSHA256(`{"plan_version":2,"timeline":{"clips":[1,3]}}`)
	if err != nil {
		t.Fatal(err)
	}
	if ha == hc {
		t.Fatal("different plan must produce a different canonical hash")
	}
}
