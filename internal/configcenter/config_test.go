package configcenter

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestPutRejectsInvalidPayload(t *testing.T) {
	for _, payload := range []json.RawMessage{nil, json.RawMessage(`{`)} {
		if err := Put(context.Background(), nil, "v1", protocol.ConfigEnvelope{Model: "m", Payload: payload}); err == nil {
			t.Fatalf("accepted invalid payload %q", payload)
		}
	}
}
