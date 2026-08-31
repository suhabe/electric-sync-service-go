package electricv1

import (
	"testing"

	"github.com/electric-sql/electric-sync-go/internal/shape"
)

func TestDecodeElectricMetadataTerms(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		data []byte
		want any
	}{
		{"version", []byte{131, 97, 1}, uint64(1)},
		{"latest name", []byte{131, 109, 0, 0, 0, 8, 'l', 'a', 't', 'e', 's', 't', '.', '0'}, "latest.0"},
		{"atom", []byte{131, 119, 4, 't', 'r', 'u', 'e'}, Atom("true")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := DecodeETF(test.data)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("DecodeETF() = %#v, want %#v", got, test.want)
			}
		})
	}
}

func TestDecodeLogOffsetMetadata(t *testing.T) {
	t.Parallel()
	// ETF map: %{tx_offset: 10, op_offset: 2}. Elixir structs add an extra
	// __struct__ entry, which MetadataOffset deliberately ignores.
	data := []byte{131, 116, 0, 0, 0, 2,
		119, 9, 't', 'x', '_', 'o', 'f', 'f', 's', 'e', 't', 97, 10,
		119, 9, 'o', 'p', '_', 'o', 'f', 'f', 's', 'e', 't', 97, 2}
	value, err := DecodeETF(data)
	if err != nil {
		t.Fatal(err)
	}
	offset, ok := MetadataOffset(value)
	if !ok || offset != (shape.Offset{TX: 10, Op: 2}) {
		t.Fatalf("offset=%v ok=%v", offset, ok)
	}
}
