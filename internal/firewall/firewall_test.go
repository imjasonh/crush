package firewall

import (
	"testing"

	pb "github.com/imjasonh/crush/gen/crush/v1"
)

func TestIsIPv4(t *testing.T) {
	tests := []struct {
		input string
		want  bool
	}{
		{"1.1.1.1", true},
		{"192.168.1.1", true},
		{"::1", false},
		{"2606:4700::1111", false},
		{"not-an-ip", false},
	}
	for _, tt := range tests {
		if got := isIPv4(tt.input); got != tt.want {
			t.Errorf("isIPv4(%q) = %v, want %v", tt.input, got, tt.want)
		}
	}
}

func TestIsIPv4CIDR(t *testing.T) {
	tests := []struct {
		input string
		want  bool
	}{
		{"10.0.0.0/8", true},
		{"192.168.0.0/16", true},
		{"::1/128", false},
		{"2001:db8::/32", false},
		{"not-a-cidr", false},
	}
	for _, tt := range tests {
		if got := isIPv4CIDR(tt.input); got != tt.want {
			t.Errorf("isIPv4CIDR(%q) = %v, want %v", tt.input, got, tt.want)
		}
	}
}

func TestApplySkipsWithoutIptables(t *testing.T) {
	// When iptables is not in PATH, Apply should return nil (graceful skip).
	t.Setenv("PATH", t.TempDir())
	err := Apply(t.Context(), &pb.NetworkPolicy{
		Allow: []string{"1.1.1.1"},
	})
	if err != nil {
		t.Fatalf("expected nil error when iptables missing, got: %v", err)
	}
}
