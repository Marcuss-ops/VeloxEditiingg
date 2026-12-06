package api

import "testing"

func TestValidateIssueM2MWorkspaceScopedSocialChannelKey(t *testing.T) {
	cases := []struct {
		name    string
		request issueM2MKeyRequest
		wantErr bool
	}{
		{
			name: "workspace bound discovery key",
			request: issueM2MKeyRequest{
				ClientID: "social-workspace-42", WorkspaceID: 42,
				Scopes: []string{"jobs.submit", "social.channels.read"},
			},
		},
		{
			name: "discovery scope requires workspace",
			request: issueM2MKeyRequest{
				ClientID: "social-global", Scopes: []string{"social.channels.read"},
			},
			wantErr: true,
		},
		{
			name: "unknown scope rejected",
			request: issueM2MKeyRequest{
				ClientID: "social-unknown", WorkspaceID: 42, Scopes: []string{"social.channels.admin"},
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateIssueM2MKeyRequest(&tc.request)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateIssueM2MKeyRequest error=%v, wantErr=%t", err, tc.wantErr)
			}
		})
	}
}
