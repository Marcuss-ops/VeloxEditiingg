package contract

import "testing"

func TestCompiledRenderPlanV2Present(t *testing.T) {
	cases := []struct {
		name  string
		raw   map[string]interface{}
		want  bool
	}{
		{"nil", nil, false},
		{"empty", map[string]interface{}{}, false},
		{"json only", map[string]interface{}{PayloadKeyCompiledRenderPlanJSON: "{}"}, true},
		{"sha only", map[string]interface{}{PayloadKeyCompiledRenderPlanSHA: "abc"}, true},
		{"both", map[string]interface{}{PayloadKeyCompiledRenderPlanJSON: "{}", PayloadKeyCompiledRenderPlanSHA: "abc"}, true},
		{"unrelated", map[string]interface{}{"video_name": "x"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := CompiledRenderPlanV2Present(tc.raw); got != tc.want {
				t.Fatalf("want %v got %v", tc.want, got)
			}
		})
	}
}
