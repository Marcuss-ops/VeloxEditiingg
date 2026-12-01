package deliveryplan

import "testing"

func TestIsRenderOnlyJSON(t *testing.T) {
	tests := []struct {
		name string
		json string
		want bool
		bad  bool
	}{
		{name: "missing defaults to delivery", json: `{"job_type":"render"}`},
		{name: "true opts out", json: `{"render_only":true}`, want: true},
		{name: "false keeps delivery", json: `{"render_only":false}`},
		{name: "wrong type is invalid", json: `{"render_only":"true"}`, bad: true},
		{name: "invalid document", json: `[]`, bad: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := IsRenderOnlyJSON([]byte(tt.json))
			if (err != nil) != tt.bad {
				t.Fatalf("error = %v, want bad=%t", err, tt.bad)
			}
			if err == nil && got != tt.want {
				t.Fatalf("IsRenderOnlyJSON() = %t, want %t", got, tt.want)
			}
		})
	}
}
