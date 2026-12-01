package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

// BenchmarkDecodeCompiledRenderPlanV2Payload measures the complete worker-side
// TaskOffer boundary: exact envelope hash verification, strict JSON decode,
// semantic validation, and canonical-form verification.
func BenchmarkDecodeCompiledRenderPlanV2Payload(b *testing.B) {
	plan := validPlanForValidation()
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		b.Fatal(err)
	}
	sum := sha256.Sum256(canonical)
	payload := map[string]interface{}{
		PayloadKeyCompiledRenderPlanJSON: string(canonical),
		PayloadKeyCompiledRenderPlanSHA:  hex.EncodeToString(sum[:]),
	}
	b.SetBytes(int64(len(canonical)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := DecodeCompiledRenderPlanV2Payload(payload); err != nil {
			b.Fatal(err)
		}
	}
}
