package main

import "testing"

func TestSandboxSessionAdvertiseURL(t *testing.T) {
	for _, tc := range []struct{ listen, override, ip, want string }{
		{":8092", "", "", "http://127.0.0.1:8092"},
		{"worker:9000", "", "", "http://worker:9000"},
		{":8092", "", "10.0.0.1", "http://10.0.0.1:8092"},
		{"worker:9000", "", "fd00::1", "http://[fd00::1]:9000"},
		{":8092", "http://worker:8092", "10.0.0.1", "http://worker:8092"},
	} {
		t.Setenv("POD_IP", tc.ip)
		t.Setenv("SANDBOX_SESSION_ADVERTISE_URL", tc.override)
		if got, err := sandboxSessionAdvertiseURL(tc.listen); err != nil || got != tc.want {
			t.Errorf("got %q, %v, want %q", got, err, tc.want)
		}
	}
	t.Setenv("SANDBOX_SESSION_ADVERTISE_URL", "")
	for _, addr := range []string{"8092", "worker:"} {
		if _, err := sandboxSessionAdvertiseURL(addr); err == nil {
			t.Errorf("accepted %q", addr)
		}
	}
}
