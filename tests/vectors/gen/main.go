package main

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"

	shared "github.com/qpubio/qpub-server/internal/config/shared"
	"github.com/qpubio/qpub-server/internal/shared/id"
)

// Emits tests/vectors/go-edefc7c.json from this repo's id encoder.
// The salt is accepted by config validation and ignored by the encoder.
func main() {
	cfg := &shared.ID{HashSalt: "unused", HashLength: 11, ULIDLength: 22}
	g, err := id.NewGenerator(cfg)
	if err != nil {
		panic(err)
	}

	ints := []int{
		0,
		1,
		9,
		10,
		61,
		62,
		63,
		100,
		124,
		1001,
		3843,
		3844,
		42001,
		1_000_000,
		math.MaxInt32,
		pow62(10) - 1,
		pow62(10),
		math.MaxInt64,
		-1,
	}

	type hashRow struct {
		Int  int    `json:"int"`
		Hash string `json:"hash"`
	}
	hashes := make([]hashRow, 0, len(ints))
	for _, n := range ints {
		hashes = append(hashes, hashRow{Int: n, Hash: g.HashID(n)})
	}

	ulidInputs := [][]byte{
		make([]byte, 16),
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		{0x01, 0x86, 0x9f, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01},
	}
	type ulidRow struct {
		BytesHex string `json:"bytes_hex"`
		ULID     string `json:"ulid"`
	}
	ulids := make([]ulidRow, 0, len(ulidInputs))
	for _, b := range ulidInputs {
		if len(b) != 16 {
			panic("ulid input must be 16 bytes")
		}
		ulids = append(ulids, ulidRow{
			BytesHex: hex.EncodeToString(b),
			ULID:     base64.RawURLEncoding.EncodeToString(b),
		})
	}

	out := struct {
		HashLength          int       `json:"hash_length"`
		Alphabet            string    `json:"alphabet"`
		SentinelProjectZero string    `json:"sentinel_project_zero"`
		HashOfZero          string    `json:"hash_of_zero"`
		HashIDs             []hashRow `json:"hashids"`
		ULIDs               []ulidRow `json:"ulids"`
	}{
		HashLength:          11,
		Alphabet:            "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz",
		SentinelProjectZero: "0",
		HashOfZero:          g.HashID(0),
		HashIDs:             hashes,
		ULIDs:               ulids,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}

func pow62(n int) int {
	v := 1
	for i := 0; i < n; i++ {
		v *= 62
	}
	return v
}
