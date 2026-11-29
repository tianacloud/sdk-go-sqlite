package tianasqlite

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type peerRequest struct {
	Baton    *string       `json:"baton"`
	Requests []wireRequest `json:"requests"`
}

func readPeer(r *bufio.Reader) (peerRequest, error) {
	req, err := http.ReadRequest(r)
	if err != nil {
		return peerRequest{}, err
	}
	defer req.Body.Close()
	if req.Method != "POST" || req.URL.Path != "/v3/pipeline" || req.Header.Get("Authorization") != "" || req.Header.Get("Proxy-Authorization") != "" {
		return peerRequest{}, fmt.Errorf("invalid inner HTTP boundary")
	}
	var p peerRequest
	err = json.NewDecoder(req.Body).Decode(&p)
	return p, err
}

const emptyResult = `{"cols":[],"rows":[],"affected_row_count":0,"last_insert_rowid":null}`

func replyBody(p peerRequest, auto bool) string {
	out := make([]string, len(p.Requests))
	baton := `"next"`
	for i, r := range p.Requests {
		switch r.Type {
		case "execute":
			out[i] = `{"type":"ok","response":{"type":"execute","result":` + emptyResult + `}}`
		case "get_autocommit":
			out[i] = fmt.Sprintf(`{"type":"ok","response":{"type":"get_autocommit","is_autocommit":%t}}`, auto)
		case "close":
			out[i] = `{"type":"ok","response":{"type":"close"}}`
			baton = "null"
		}
	}
	return `{"baton":` + baton + `,"base_url":null,"results":[` + strings.Join(out, ",") + `]}`
}
func writeReply(w io.Writer, body string) {
	_, _ = fmt.Fprintf(w, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
}
func TestUnsafeResponsesNeverReplay(t *testing.T) {
	for _, kind := range []string{"lost", "redirect", "base-url", "oversized", "width", "integer-overflow", "bad-baton", "unrecognized-error"} {
		t.Run(kind, func(t *testing.T) {
			var sends atomic.Int32
			cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
				reader := bufio.NewReader(r)
				for {
					req, err := readPeer(reader)
					if err != nil {
						return
					}
					if req.Requests[0].Type == "close" {
						writeReply(w, replyBody(req, true))
						continue
					}
					sends.Add(1)
					body := replyBody(req, true)
					switch kind {
					case "lost":
						_, _ = io.WriteString(w, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
						return
					case "redirect":
						_, _ = io.WriteString(w, "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://evil.example.test/\r\nContent-Length: 0\r\n\r\n")
						return
					case "base-url":
						body = strings.Replace(body, `"base_url":null`, `"base_url":"https://evil.example.test"`, 1)
					case "oversized":
						_, _ = fmt.Fprintf(w, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n", maxBytes+1)
						return
					case "width":
						body = strings.Replace(body, `"rows":[]`, `"rows":[[{"type":"null"}]]`, 1)
					case "integer-overflow":
						body = strings.Replace(body, emptyResult, `{"cols":[{"name":"x"}],"rows":[[{"type":"integer","value":"9223372036854775808"}]],"affected_row_count":0}`, 1)
					case "bad-baton":
						body = strings.Replace(body, `"baton":"next"`, `"baton":null`, 1)
					case "unrecognized-error":
						body = `{"baton":"next","results":[{"type":"error","error":{"code":"CUSTOM_PROTOCOL_ERROR","message":"custom protocol error details"}},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}}]}`
					}
					writeReply(w, body)
				}
			})
			connector, err := NewConnector(cfg)
			if err != nil {
				t.Fatal(err)
			}
			db := sql.OpenDB(connector)
			defer db.Close()
			_, err = db.ExecContext(context.Background(), "INSERT INTO t VALUES(1)")
			var diagnosed *Error
			if !errors.As(err, &diagnosed) || !diagnosed.OutcomeUnknown {
				t.Fatalf("expected uncertain outcome, got %v", err)
			}
			if kind == "unrecognized-error" {
				if diagnosed.Code != "CUSTOM_PROTOCOL_ERROR" || diagnosed.Message != "custom protocol error details" {
					t.Fatalf("unrecognized protocol error was altered: %+v", diagnosed)
				}
			}
			if sends.Load() != 1 {
				t.Fatalf("write replayed %d times", sends.Load())
			}
		})
	}
}

func TestRawProtocolErrorPassthrough(t *testing.T) {
	cases := []struct {
		name           string
		wireErr        string
		wantCode       string
		wantMessage    string
		wantUnknown    bool
		wantErrString  string
		wantSubstrings []string
	}{
		{
			name:           "sqlite error with message",
			wireErr:        `{"code":"SQLITE_ERROR","message":"duplicate column name: merchant_id"}`,
			wantCode:       "SQLITE_ERROR",
			wantMessage:    "duplicate column name: merchant_id",
			wantUnknown:    false,
			wantErrString:  "tiana sqlite: SQLITE_ERROR: duplicate column name: merchant_id",
			wantSubstrings: []string{"duplicate column"},
		},
		{
			name:          "arbitrary code and message preserved verbatim",
			wireErr:       `{"code":"CUSTOM_ENGINE_ERR","message":"constraint failed: users.email must be unique (row 42)"}`,
			wantCode:      "CUSTOM_ENGINE_ERR",
			wantMessage:   "constraint failed: users.email must be unique (row 42)",
			wantUnknown:   true,
			wantErrString: "tiana sqlite: CUSTOM_ENGINE_ERR: constraint failed: users.email must be unique (row 42) (outcome unknown; do not replay)",
		},
		{
			name:          "code only",
			wireErr:       `{"code":"SQLITE_BUSY"}`,
			wantCode:      "SQLITE_BUSY",
			wantMessage:   "",
			wantUnknown:   false,
			wantErrString: "tiana sqlite: SQLITE_BUSY",
		},
		{
			name:          "message only",
			wireErr:       `{"message":"near \"FROM\": syntax error"}`,
			wantCode:      "",
			wantMessage:   `near "FROM": syntax error`,
			wantUnknown:   true,
			wantErrString: `tiana sqlite: near "FROM": syntax error (outcome unknown; do not replay)`,
		},
		{
			name:          "empty error object falls back to SQL_ERROR",
			wireErr:       `{}`,
			wantCode:      "SQL_ERROR",
			wantMessage:   "",
			wantUnknown:   true,
			wantErrString: "tiana sqlite: SQL_ERROR (outcome unknown; do not replay)",
		},
	}

	for _, tc := range cases {
		for _, mode := range []string{"database/sql", "session"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
					reader := bufio.NewReader(r)
					for {
						req, err := readPeer(reader)
						if err != nil {
							return
						}
						if req.Requests[0].Type == "close" {
							writeReply(w, replyBody(req, true))
							continue
						}
						body := `{"baton":"next","results":[{"type":"error","error":` + tc.wireErr + `},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}}]}`
						writeReply(w, body)
					}
				})

				var err error
				if mode == "database/sql" {
					connector, cErr := NewConnector(cfg)
					if cErr != nil {
						t.Fatal(cErr)
					}
					db := sql.OpenDB(connector)
					defer db.Close()
					_, err = db.ExecContext(context.Background(), "ALTER TABLE orders ADD COLUMN merchant_id TEXT")
				} else {
					s, sErr := NewSession(cfg)
					if sErr != nil {
						t.Fatal(sErr)
					}
					defer s.Close()
					_, err = s.Execute(context.Background(), "ALTER TABLE orders ADD COLUMN merchant_id TEXT")
				}

				var typed *Error
				if !errors.As(err, &typed) {
					t.Fatalf("expected *Error, got %T: %v", err, err)
				}
				if typed.Code != tc.wantCode {
					t.Errorf("Code = %q, want %q", typed.Code, tc.wantCode)
				}
				if typed.Message != tc.wantMessage {
					t.Errorf("Message = %q, want %q", typed.Message, tc.wantMessage)
				}
				if typed.OutcomeUnknown != tc.wantUnknown {
					t.Errorf("OutcomeUnknown = %v, want %v", typed.OutcomeUnknown, tc.wantUnknown)
				}
				if got := typed.Error(); got != tc.wantErrString {
					t.Errorf("Error() = %q, want %q", got, tc.wantErrString)
				}
				for _, sub := range tc.wantSubstrings {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("err.Error() = %q, want substring %q", err.Error(), sub)
					}
				}
			})
		}
	}
}

func TestClientCredentialsNotLeaked(t *testing.T) {
	const secretBaton = "secret-internal-baton-value"
	cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		req, err := readPeer(reader)
		if err != nil {
			return
		}
		writeReply(w, strings.Replace(replyBody(req, true), `"next"`, `"`+secretBaton+`"`, 1))
		if _, err = readPeer(reader); err != nil {
			return
		}
		// Drop connection mid-response so a transport error occurs while baton is active.
		_, _ = io.WriteString(w, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
	})

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	formatted := fmt.Sprintf("%v %+v %v %+v", cfg, cfg, connector, connector)
	if strings.Contains(formatted, "opaque-group-secret-with-arbitrary-prefix-and-length") {
		t.Fatalf("client token leaked in formatted Config/Connector: %s", formatted)
	}

	s, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Execute(context.Background(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Execute(context.Background(), "SELECT 2")
	if err == nil {
		t.Fatal("expected transport error")
	}
	errText := fmt.Sprintf("%v %+v %#v", err, err, err)
	if strings.Contains(errText, "opaque-group-secret-with-arbitrary-prefix-and-length") || strings.Contains(errText, secretBaton) {
		t.Fatalf("client credentials or baton leaked in error: %s", errText)
	}
}
func TestCancellationAndInputBeforeSend(t *testing.T) {
	var sends atomic.Int32
	cfg, connects := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		if _, err := readPeer(bufio.NewReader(r)); err != nil {
			return
		}
		sends.Add(1)
		_, _ = io.Copy(io.Discard, r)
	})
	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = db.ExecContext(ctx, "INSERT INTO t VALUES(1)"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if connects.Load() != 0 {
		t.Fatal("pre-canceled request dialed")
	}
	// Acquire once before testing local validation and cancellation.
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = conn.ExecContext(context.Background(), "INSERT INTO t VALUES(?)", strings.Repeat("x", maxBytes+1)); err == nil {
		t.Fatal("oversized argument accepted")
	}
	if sends.Load() != 0 {
		t.Fatal("invalid input reached server")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES(1)")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("context cause lost: %v", err)
	}
	if sends.Load() != 1 {
		t.Fatal("timeout request replayed")
	}
}
func TestCommitResponseLossNeverReplays(t *testing.T) {
	var commits atomic.Int32
	cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		for {
			req, err := readPeer(reader)
			if err != nil {
				return
			}
			if req.Requests[0].Stmt != nil && req.Requests[0].Stmt.SQL == "COMMIT" {
				commits.Add(1)
				return
			}
			writeReply(w, replyBody(req, false))
		}
	})
	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(context.Background(), "INSERT INTO t VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	err = tx.Commit()
	var e *Error
	if !errors.As(err, &e) || !e.OutcomeUnknown || commits.Load() != 1 {
		t.Fatalf("unsafe commit: %v count %d", err, commits.Load())
	}
}

func TestTransactionSQLPrefixes(t *testing.T) {
	for _, q := range []string{"; COMMIT", "; /* leading */ COMMIT", "\ufeffROLLBACK", "; -- leading\n; SAVEPOINT x", "\ufeff ; BEGIN"} {
		if !transactionSQL(q) {
			t.Errorf("transaction control prefix bypassed guard: %q", q)
		}
	}
}
