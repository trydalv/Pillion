package session

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestCatalogVectors(t *testing.T) {
	data, err := os.ReadFile("../../fixtures/catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	var c struct {
		ID, Key, Subject string
		Writers          []struct {
			Ref, FramedHex string
			RegistryID     uint32
		}
	}
	if err = json.Unmarshal(data, &c); err != nil {
		t.Fatal(err)
	}
	if c.ID != "transfers-v1" || c.Key != "raw" || c.Subject != "transfers-value" || len(c.Writers) != 2 {
		t.Fatal("unexpected fixture catalog")
	}
	datum := binary.AppendVarint(nil, 7)
	datum = binary.AppendVarint(datum, 200)
	if base64.StdEncoding.EncodeToString(datum) != "DpAD" {
		t.Fatal("example payload mismatch")
	}
	for i, w := range c.Writers {
		if i == 1 {
			datum = append(binary.AppendVarint(datum, 3), "EUR"...)
		}
		wire, err := Frame(w.RegistryID, datum)
		if err != nil || w.Ref != []string{"transfer/1", "transfer/2"}[i] || hex.EncodeToString(wire) != w.FramedHex {
			t.Fatalf("bad vector %s", w.Ref)
		}
	}
}
