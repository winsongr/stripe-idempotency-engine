package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/url"
	"sort"
	"strings"
)

// Fingerprint computes a deterministic SHA-256 digest of the request identity:
//
//	SHA-256(METHOD + "\n" + path + "\n" + sorted_query + "\n" + SHA-256(body))
//
// The body is pre-hashed so the outer hash input is fixed-length regardless of
// payload size. Query parameters are sorted so ?a=1&b=2 equals ?b=2&a=1.
func Fingerprint(method, rawPath string, rawQuery string, body []byte) string {
	bodyHash := sha256.Sum256(body)
	sortedQuery := sortQuery(rawQuery)

	h := sha256.New()
	h.Write([]byte(strings.ToUpper(method)))
	h.Write([]byte("\n"))
	h.Write([]byte(rawPath))
	h.Write([]byte("\n"))
	h.Write([]byte(sortedQuery))
	h.Write([]byte("\n"))
	h.Write(bodyHash[:])

	return hex.EncodeToString(h.Sum(nil))
}

func FingerprintFromRequest(r *http.Request, body []byte) string {
	return Fingerprint(r.Method, r.URL.Path, r.URL.RawQuery, body)
}

func sortQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		return rawQuery
	}
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var sb strings.Builder
	for i, k := range keys {
		vs := vals[k]
		sort.Strings(vs)
		for j, v := range vs {
			if i > 0 || j > 0 {
				sb.WriteByte('&')
			}
			sb.WriteString(url.QueryEscape(k))
			sb.WriteByte('=')
			sb.WriteString(url.QueryEscape(v))
		}
	}
	return sb.String()
}
