package cmd

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestDirUsageQueryFormat(t *testing.T) {
	for _, bad := range []string{"[]", "null", "[null]", `{"bucket":"test","prefixes":[]}`, `[{"bucket":".minio.sys","prefixes":[""]}]`, `{"bucket":"test","prefixes":[""]} {}`} {
		if _, _, err := decodeUsageQueries(strings.NewReader(bad)); err == nil {
			t.Fatal(bad)
		}
	}
	q, b, err := decodeUsageQueries(strings.NewReader("  " + `{"bucket":"test","prefixes":[""]}`))
	if err != nil || b || len(q) != 1 {
		t.Fatal(q, b, err)
	}
	large := make([]dirUsageQuery, 101)
	for i := range large {
		large[i] = dirUsageQuery{fmt.Sprintf("bucket-%d", i), []string{""}}
	}
	large[0].Prefixes = strings.Split(strings.Repeat(strings.Repeat("x", 800)+",", 3000), ",")
	data, _ := json.Marshal(large)
	q, b, err = decodeUsageQueries(strings.NewReader(" \n" + string(data)))
	if err != nil || !b || len(q) != 101 || len(q[0].Prefixes) != 3001 {
		t.Fatal("large batch", err)
	}
}
