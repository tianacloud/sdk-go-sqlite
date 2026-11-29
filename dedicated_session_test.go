package tianasqlite

import (
	"bufio"
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDedicatedSessionPreservesRawTransactions(t *testing.T) {
	auto := true
	var queries []string
	var queryMu sync.Mutex
	cfg, connects := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		for {
			req, err := readPeer(reader)
			if err != nil {
				return
			}
			if req.Requests[0].Stmt != nil {
				q := req.Requests[0].Stmt.SQL
				queryMu.Lock()
				queries = append(queries, q)
				queryMu.Unlock()
				if strings.HasPrefix(q, "BEGIN") {
					auto = false
				}
				if q == "COMMIT" {
					auto = true
				}
			}
			writeReply(w, replyBody(req, auto))
		}
	})
	session, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if connects.Load() != 0 {
		t.Fatal("constructor dialed")
	}
	if autocommit, known := session.Autocommit(); !autocommit || !known {
		t.Fatal("initial state")
	}
	result, err := session.Execute(context.Background(), "BEGIN IMMEDIATE")
	if err != nil || !result.Valid() {
		t.Fatal(err)
	}
	if autocommit, known := session.Autocommit(); autocommit || !known {
		t.Fatal("transaction state")
	}
	if _, err = session.Execute(context.Background(), "COMMIT"); err != nil {
		t.Fatal(err)
	}
	if _, err = session.ExecuteAndClose(context.Background(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if err = session.Close(); err != nil {
		t.Fatal(err)
	}
	queryMu.Lock()
	defer queryMu.Unlock()
	if connects.Load() != 1 || strings.Join(queries, ";") != "BEGIN IMMEDIATE;COMMIT;SELECT 1" {
		t.Fatal("unexpected reconnect or SQL rewriting")
	}
	if _, err = session.Execute(context.Background(), "SELECT 2"); err == nil {
		t.Fatal("closed session reused")
	}
}
func TestDedicatedSessionNoSQLNoDial(t *testing.T) {
	cfg, count := gatewayFixture(t, func(io.Reader, io.Writer) { t.Error("unexpected dial") })
	session, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = session.Close(); err != nil {
		t.Fatal(err)
	}
	if count.Load() != 0 {
		t.Fatal("closing unused session dialed")
	}
}

func TestDedicatedSessionNeverReusesInvalidBaton(t *testing.T) {
	var requests atomic.Int32
	cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		for {
			req, err := readPeer(reader)
			if err != nil {
				return
			}
			requests.Add(1)
			if req.Requests[0].Type == "close" {
				writeReply(w, replyBody(req, true))
				continue
			}
			writeReply(w, `{"baton":"untrusted","results":[{"type":"ok","response":{"type":"execute","result":{"cols":[],"rows":[[{"type":"null"}]],"affected_row_count":0}}},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}}]}`)
		}
	})
	session, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.Execute(context.Background(), "SELECT 1"); err == nil {
		t.Fatal("invalid result accepted")
	}
	_ = session.Close()
	if requests.Load() != 1 {
		t.Fatal("untrusted baton used for cleanup")
	}
}

func TestDedicatedSessionPreservesUnsignedRowCount(t *testing.T) {
	cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		_, _ = readPeer(reader)
		writeReply(w, `{"baton":null,"results":[{"type":"ok","response":{"type":"execute","result":{"cols":[],"rows":[],"affected_row_count":18446744073709551615}}},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}},{"type":"ok","response":{"type":"close"}}]}`)
		// Keep CONNECT alive until the client closes; returning a handler with
		// an open request body can race its response with an HTTP/2 reset.
		_, _ = readPeer(reader)
	})
	s, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r, err := s.ExecuteAndClose(context.Background(), "SELECT 1")
	if err != nil || r == nil || r.Affected == nil || *r.Affected != math.MaxUint64 {
		t.Fatalf("lossless metadata rejected: %v", err)
	}
}

func TestDedicatedSessionReportsFailedFallbackClose(t *testing.T) {
	cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		req, err := readPeer(reader)
		if err != nil {
			return
		}
		writeReply(w, replyBody(req, false))
		_, _ = readPeer(reader) // Close received; lose its acknowledgment.
	})
	s, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Execute(context.Background(), "BEGIN"); err != nil {
		t.Fatal(err)
	}
	_, err = s.ExecuteAndClose(context.Background(), "") // local validation error, but transaction already exists
	var typed *Error
	if !errors.As(err, &typed) || !typed.OutcomeUnknown {
		t.Fatalf("lost close hidden by local error: %v", err)
	}
}

func TestDedicatedSessionCanceledExecuteAndCloseReleasesSession(t *testing.T) {
	var closes atomic.Int32
	cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		for {
			req, err := readPeer(reader)
			if err != nil {
				return
			}
			if req.Requests[0].Type == "close" {
				closes.Add(1)
			}
			writeReply(w, replyBody(req, false))
		}
	})
	s, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Execute(context.Background(), "BEGIN"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = s.ExecuteAndClose(ctx, "SELECT 1"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if closes.Load() != 1 {
		t.Fatal("canceled ExecuteAndClose left session open")
	}
}

// Parse rejection occurs before execution; losing a confirmed transaction or
// poisoning a healthy stream on this response would break shell recovery.
func TestDedicatedSessionParseRejectionKeepsConfirmedState(t *testing.T) {
	for _, inTransaction := range []bool{false, true} {
		t.Run(map[bool]string{false: "autocommit", true: "transaction"}[inTransaction], func(t *testing.T) {
			auto := true
			var queries []string
			var mu sync.Mutex
			cfg, connects := gatewayFixture(t, func(r io.Reader, w io.Writer) {
				reader := bufio.NewReader(r)
				for {
					req, err := readPeer(reader)
					if err != nil {
						return
					}
					if req.Requests[0].Stmt != nil {
						q := req.Requests[0].Stmt.SQL
						mu.Lock()
						queries = append(queries, q)
						mu.Unlock()
						switch q {
						case "BEGIN":
							auto = false
						case "ROLLBACK":
							auto = true
						}
						if q == "SELECT FROM;" {
							state := "true"
							if !auto {
								state = "false"
							}
							writeReply(w, `{"baton":"next","results":[{"type":"error","error":{"code":"SQL_PARSE_ERROR"}},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":`+state+`}}]}`)
							continue
						}
					}
					writeReply(w, replyBody(req, auto))
				}
			})
			s, err := NewSession(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if inTransaction {
				if _, err = s.Execute(context.Background(), "BEGIN"); err != nil {
					t.Fatal(err)
				}
			}
			_, err = s.Execute(context.Background(), "SELECT FROM;")
			var e *Error
			if !errors.As(err, &e) || e.Code != "SQL_PARSE_ERROR" || e.OutcomeUnknown {
				t.Fatalf("definite parse rejection became %v", err)
			}
			if actual, known := s.Autocommit(); !known || actual == inTransaction {
				t.Fatalf("state lost: auto=%v known=%v", actual, known)
			}
			if _, err = s.Execute(context.Background(), "SELECT 1;"); err != nil {
				t.Fatalf("healthy session discarded: %v", err)
			}
			if inTransaction {
				if _, err = s.Execute(context.Background(), "ROLLBACK"); err != nil {
					t.Fatal(err)
				}
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			want := "SELECT FROM;;SELECT 1;"
			if inTransaction {
				want = "BEGIN;" + want + ";ROLLBACK"
			}
			if connects.Load() != 1 || strings.Join(queries, ";") != want {
				t.Fatalf("replayed or reconnected: connects=%d queries=%v", connects.Load(), queries)
			}
		})
	}
}

func TestDedicatedSessionUnrecognizedSQLErrorStillPoisons(t *testing.T) {
	var requests atomic.Int32
	cfg, connects := gatewayFixture(t, func(r io.Reader, w io.Writer) {
		reader := bufio.NewReader(r)
		for {
			req, err := readPeer(reader)
			if err != nil {
				return
			}
			requests.Add(1)
			if req.Requests[0].Stmt == nil {
				t.Error("unknown response must not authorize cleanup")
				return
			}
			writeReply(w, `{"baton":"unknown","results":[{"type":"error","error":{"code":"FUTURE_UNQUALIFIED_ERROR","message":"unqualified engine error"}},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}}]}`)
		}
	})
	s, err := NewSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Execute(context.Background(), "INSERT INTO t VALUES(1)")
	var e *Error
	if !errors.As(err, &e) || !e.OutcomeUnknown {
		t.Fatalf("unqualified code became retryable: %v", err)
	}
	if e.Code != "FUTURE_UNQUALIFIED_ERROR" || e.Message != "unqualified engine error" {
		t.Fatalf("raw error fields not preserved: code=%q message=%q", e.Code, e.Message)
	}
	if _, known := s.Autocommit(); known {
		t.Fatal("unknown response became known state")
	}
	if _, err = s.Execute(context.Background(), "SELECT 1"); err == nil {
		t.Fatal("unknown session reused")
	}
	_ = s.Close()
	if requests.Load() != 1 || connects.Load() != 1 {
		t.Fatalf("unknown operation replayed or cleaned up: requests=%d connects=%d", requests.Load(), connects.Load())
	}
}

func TestDedicatedSessionAuxiliaryStepErrorsPreserveRawProtocolError(t *testing.T) {
	t.Run("execute ok get_autocommit error", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			if _, err := readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":"next","results":[{"type":"ok","response":{"type":"execute","result":`+emptyResult+`}},{"type":"error","error":{"code":"RESPONSE_TOO_LARGE","message":"autocommit step exceeded cap"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		_, err = s.Execute(context.Background(), "SELECT 1")
		var typed *Error
		if !errors.As(err, &typed) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if typed.Code != "RESPONSE_TOO_LARGE" || typed.Message != "autocommit step exceeded cap" || !typed.OutcomeUnknown {
			t.Fatalf("unexpected error: %+v", typed)
		}
		if typed.RequestID == "" || typed.RequestID != s.RequestID() {
			t.Fatalf("RequestID = %q, session RequestID = %q", typed.RequestID, s.RequestID())
		}
		if got := err.Error(); got != "tiana sqlite: RESPONSE_TOO_LARGE: autocommit step exceeded cap (outcome unknown; do not replay)" {
			t.Fatalf("Error() = %q", got)
		}
		if _, known := s.Autocommit(); known {
			t.Fatal("poisoned session reported known autocommit")
		}
		if _, err = s.Execute(context.Background(), "SELECT 2"); err == nil {
			t.Fatal("poisoned session reused")
		}
	})

	t.Run("execute and autocommit ok close error", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			if _, err := readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":null,"results":[{"type":"ok","response":{"type":"execute","result":`+emptyResult+`}},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}},{"type":"error","error":{"code":"CUSTOM_CLOSE_ERR","message":"stream close rejected"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		_, err = s.ExecuteAndClose(context.Background(), "SELECT 1")
		var typed *Error
		if !errors.As(err, &typed) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if typed.Code != "CUSTOM_CLOSE_ERR" || typed.Message != "stream close rejected" || !typed.OutcomeUnknown {
			t.Fatalf("unexpected error: %+v", typed)
		}
		if typed.RequestID == "" || typed.RequestID != s.RequestID() {
			t.Fatalf("RequestID = %q, session RequestID = %q", typed.RequestID, s.RequestID())
		}
		if got := err.Error(); got != "tiana sqlite: CUSTOM_CLOSE_ERR: stream close rejected (outcome unknown; do not replay)" {
			t.Fatalf("Error() = %q", got)
		}
	})

	t.Run("execute error not masked by get_autocommit error", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			if _, err := readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":"next","results":[{"type":"error","error":{"code":"SQLITE_ERROR","message":"duplicate column name: merchant_id"}},{"type":"error","error":{"code":"RESPONSE_TOO_LARGE","message":"autocommit failed"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		_, err = s.Execute(context.Background(), "ALTER TABLE orders ADD COLUMN merchant_id TEXT")
		var typed *Error
		if !errors.As(err, &typed) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if typed.Code != "SQLITE_ERROR" || typed.Message != "duplicate column name: merchant_id" || !typed.OutcomeUnknown {
			t.Fatalf("primary SQL error masked or outcome not marked unknown: %+v", typed)
		}
		if typed.RequestID == "" || typed.RequestID != s.RequestID() {
			t.Fatalf("RequestID = %q, session RequestID = %q", typed.RequestID, s.RequestID())
		}
		if !strings.Contains(err.Error(), "duplicate column name: merchant_id") {
			t.Fatalf("Error() missing primary message: %q", err.Error())
		}
		if _, known := s.Autocommit(); known {
			t.Fatal("poisoned session reported known autocommit")
		}
		if _, err = s.Execute(context.Background(), "SELECT 1"); err == nil {
			t.Fatal("poisoned session reused")
		}
	})

	t.Run("execute error not masked by close error", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			if _, err := readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":null,"results":[{"type":"error","error":{"code":"SQLITE_ERROR","message":"duplicate column name: merchant_id"}},{"type":"ok","response":{"type":"get_autocommit","is_autocommit":true}},{"type":"error","error":{"code":"CUSTOM_CLOSE_ERR","message":"close failed"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		_, err = s.ExecuteAndClose(context.Background(), "ALTER TABLE orders ADD COLUMN merchant_id TEXT")
		var typed *Error
		if !errors.As(err, &typed) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if typed.Code != "SQLITE_ERROR" || typed.Message != "duplicate column name: merchant_id" || !typed.OutcomeUnknown {
			t.Fatalf("primary SQL error masked or outcome not marked unknown: %+v", typed)
		}
		if typed.RequestID == "" || typed.RequestID != s.RequestID() {
			t.Fatalf("RequestID = %q, session RequestID = %q", typed.RequestID, s.RequestID())
		}
		if !strings.Contains(err.Error(), "duplicate column name: merchant_id") {
			t.Fatalf("Error() missing primary message: %q", err.Error())
		}
	})

	t.Run("standalone CloseContext protocol error", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			req, err := readPeer(reader)
			if err != nil {
				return
			}
			writeReply(w, replyBody(req, true))
			if _, err = readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":null,"results":[{"type":"error","error":{"code":"STREAM_CLOSE_ERROR","message":"cannot finalize stream"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.Execute(context.Background(), "SELECT 1"); err != nil {
			t.Fatal(err)
		}
		err = s.CloseContext(context.Background())
		var typed *Error
		if !errors.As(err, &typed) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if typed.Code != "STREAM_CLOSE_ERROR" || typed.Message != "cannot finalize stream" || !typed.OutcomeUnknown {
			t.Fatalf("unexpected CloseContext error: %+v", typed)
		}
		if typed.RequestID == "" || typed.RequestID != s.RequestID() {
			t.Fatalf("RequestID = %q, session RequestID = %q", typed.RequestID, s.RequestID())
		}
		if got := err.Error(); got != "tiana sqlite: STREAM_CLOSE_ERROR: cannot finalize stream (outcome unknown; do not replay)" {
			t.Fatalf("Error() = %q", got)
		}
	})

	t.Run("ExecuteAndClose fallback close preserves remote error and cause", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			req, err := readPeer(reader)
			if err != nil {
				return
			}
			writeReply(w, replyBody(req, false))
			if _, err = readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":null,"results":[{"type":"error","error":{"code":"FALLBACK_CLOSE_ERR","message":"remote cleanup rejected"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if _, err = s.Execute(context.Background(), "BEGIN"); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = s.ExecuteAndClose(ctx, "SELECT 1")
		var typed *Error
		if !errors.As(err, &typed) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if typed.Code != "FALLBACK_CLOSE_ERR" || typed.Message != "remote cleanup rejected" || !typed.OutcomeUnknown {
			t.Fatalf("fallback close lost remote diagnostics: %+v", typed)
		}
		if typed.RequestID == "" || typed.RequestID != s.RequestID() {
			t.Fatalf("RequestID = %q, session RequestID = %q", typed.RequestID, s.RequestID())
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("fallback close dropped wrapped cancel cause: %v", err)
		}
		if got := err.Error(); got != "tiana sqlite: FALLBACK_CLOSE_ERR: remote cleanup rejected (outcome unknown; do not replay)" {
			t.Fatalf("Error() = %q", got)
		}
	})

	t.Run("execute ok get_autocommit and close both error chained", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			if _, err := readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":null,"results":[{"type":"ok","response":{"type":"execute","result":`+emptyResult+`}},{"type":"error","error":{"code":"AUTOCOMMIT_ERR","message":"autocommit step failed"}},{"type":"error","error":{"code":"CLOSE_STEP_ERR","message":"close step failed"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		_, err = s.ExecuteAndClose(context.Background(), "SELECT 1")
		var first *Error
		if !errors.As(err, &first) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if first.Code != "AUTOCOMMIT_ERR" || first.Message != "autocommit step failed" || !first.OutcomeUnknown || first.RequestID == "" || first.RequestID != s.RequestID() {
			t.Fatalf("unexpected top error: %+v (session reqID=%q)", first, s.RequestID())
		}
		var second *Error
		if !errors.As(first.Unwrap(), &second) {
			t.Fatalf("missing chained close error: %v", first.Unwrap())
		}
		if second.Code != "CLOSE_STEP_ERR" || second.Message != "close step failed" || !second.OutcomeUnknown || second.RequestID != s.RequestID() {
			t.Fatalf("unexpected chained close error: %+v (session reqID=%q)", second, s.RequestID())
		}
		if second.Unwrap() != nil {
			t.Fatalf("unexpected extra wrapped error: %v", second.Unwrap())
		}
		if _, known := s.Autocommit(); known {
			t.Fatal("failed session reported known autocommit")
		}
		if _, err = s.Execute(context.Background(), "SELECT 2"); err == nil {
			t.Fatal("failed session reused")
		}
	})

	t.Run("execute get_autocommit and close all error chained", func(t *testing.T) {
		cfg, _ := gatewayFixture(t, func(r io.Reader, w io.Writer) {
			reader := bufio.NewReader(r)
			if _, err := readPeer(reader); err != nil {
				return
			}
			writeReply(w, `{"baton":null,"results":[{"type":"error","error":{"code":"SQLITE_ERROR","message":"duplicate column name: merchant_id"}},{"type":"error","error":{"code":"AUTOCOMMIT_ERR","message":"autocommit step failed"}},{"type":"error","error":{"code":"CLOSE_STEP_ERR","message":"close step failed"}}]}`)
			_, _ = readPeer(reader)
		})
		s, err := NewSession(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		_, err = s.ExecuteAndClose(context.Background(), "ALTER TABLE orders ADD COLUMN merchant_id TEXT")
		var first *Error
		if !errors.As(err, &first) {
			t.Fatalf("expected *Error, got %T: %v", err, err)
		}
		if first.Code != "SQLITE_ERROR" || first.Message != "duplicate column name: merchant_id" || !first.OutcomeUnknown || first.RequestID == "" || first.RequestID != s.RequestID() {
			t.Fatalf("unexpected top SQL error: %+v (session reqID=%q)", first, s.RequestID())
		}
		var second *Error
		if !errors.As(first.Unwrap(), &second) {
			t.Fatalf("missing chained autocommit error: %v", first.Unwrap())
		}
		if second.Code != "AUTOCOMMIT_ERR" || second.Message != "autocommit step failed" || !second.OutcomeUnknown || second.RequestID != s.RequestID() {
			t.Fatalf("unexpected chained autocommit error: %+v (session reqID=%q)", second, s.RequestID())
		}
		var third *Error
		if !errors.As(second.Unwrap(), &third) {
			t.Fatalf("missing chained close error: %v", second.Unwrap())
		}
		if third.Code != "CLOSE_STEP_ERR" || third.Message != "close step failed" || !third.OutcomeUnknown || third.RequestID != s.RequestID() {
			t.Fatalf("unexpected chained close error: %+v (session reqID=%q)", third, s.RequestID())
		}
		if third.Unwrap() != nil {
			t.Fatalf("unexpected extra wrapped error: %v", third.Unwrap())
		}
		if _, known := s.Autocommit(); known {
			t.Fatal("failed session reported known autocommit")
		}
		if _, err = s.Execute(context.Background(), "SELECT 2"); err == nil {
			t.Fatal("failed session reused")
		}
	})
}
