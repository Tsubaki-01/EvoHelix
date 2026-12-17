package sandbox

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestExecOutputLimit(t *testing.T) {
	out := execBuffer{limit: execOutputLimit}
	for _, chunk := range [][]byte{[]byte("prefix"), bytes.Repeat([]byte("x"), execOutputLimit), []byte("more")} {
		if n, err := out.Write(chunk); n != len(chunk) || err != nil {
			t.Fatalf("write: %d %v", n, err)
		}
	}
	if len(out.data) != execOutputLimit || !bytes.HasPrefix(out.data, []byte("prefix")) {
		t.Fatalf("captured %d bytes", len(out.data))
	}
}

func TestBuildExecPayload(t *testing.T) {
	spec := protocol.SandboxExecSpec{
		Files: map[string]string{
			"tests": "blocked", "./tests/test.py": "tampered", `tests\sub\case.py`: "tampered",
			"pkg/../tests//other.py": "tampered", "config/key": "blocked",
			"tests_extra/test.py": "ok", "config/keys": "ok", "./main.py": "code",
		},
		ProtectedPaths: []string{"", "./tests/", `.\config\key`},
		OverlayFiles:   map[string]string{"tests/test.py": "trusted", "./main.py": "override"},
		Command:        []string{"python", "main.py"},
	}
	original := maps.Clone(spec.Files)
	overlays := maps.Clone(spec.OverlayFiles)
	payload, err := buildExecPayload(spec, 75.5)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Files        map[string]string
		OverlayFiles map[string]string `json:"overlay_files"`
		Command      []string
		Seconds      float64
	}
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"tests_extra/test.py": "ok", "config/keys": "ok", "./main.py": "code"}
	if !maps.Equal(got.Files, want) || !maps.Equal(got.OverlayFiles, overlays) ||
		!slices.Equal(got.Command, spec.Command) || got.Seconds != 75.5 {
		t.Fatalf("unexpected payload: %s", payload)
	}
	if !maps.Equal(spec.Files, original) || !maps.Equal(spec.OverlayFiles, overlays) {
		t.Fatalf("modified input: %+v", spec)
	}
}
