package analytics2ga4

import (
	"bytes"
	jsonv1 "encoding/json"
	"testing"
)

func TestJSONMarshalPreservesLegacyPayload(t *testing.T) {
	for _, payload := range []ga4Payload{
		{},
		{ClientID: "client", Events: []ga4Event{{Name: "empty_params"}}},
		{ClientID: "client", UserID: "user", Events: []ga4Event{{
			Name: "special_text", Params: map[string]string{"z": "<html>&", "a": "Привет\u2028world"},
		}}},
	} {
		want, err := jsonv1.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		got, err := jsonMarshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("JSON = %s, legacy = %s", got, want)
		}
	}
}
