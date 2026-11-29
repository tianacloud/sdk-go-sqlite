package tianasqlite

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
)

func TestBatonRejectionIsKnownButSessionIsLost(t *testing.T) {
	for _, tc := range []struct {
		name, body          string
		incomplete, unknown bool
		wantCode, wantMsg   string
	}{
		{"baton rejected", `{"code":"BATON_INVALID","message":"baton expired"}`, false, false, "BATON_INVALID", "baton expired"},
		{"malformed rejection", `{"code":"BATON_INVALID","Code":123}`, false, true, "HTTP_REJECTED", ""},
		{"incomplete rejection", `{"code":"BATON_INVALID"}`, true, true, "RESPONSE_INCOMPLETE_OR_TOO_LARGE", ""},
		{"unrecognized rejection", `{"code":"OTHER","message":"custom rejection"}`, false, true, "OTHER", "custom rejection"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, connects := gatewayFixture(t, func(r io.Reader, w io.Writer) {
				reader := bufio.NewReader(r)
				req, err := readPeer(reader)
				if err != nil {
					return
				}
				writeReply(w, replyBody(req, true))
				if _, err = readPeer(reader); err != nil {
					return
				}
				size := len(tc.body)
				if tc.incomplete {
					size++
				}
				fmt.Fprintf(w, "HTTP/1.1 400 Bad Request\r\nContent-Length: %d\r\n\r\n%s", size, tc.body)
				if !tc.incomplete {
					_, _ = readPeer(reader)
				}
			})
			s, err := NewSession(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err = s.Execute(context.Background(), "SELECT 1"); err != nil {
				t.Fatal(err)
			}
			_, err = s.Execute(context.Background(), "INSERT INTO t VALUES(1)")
			var typed *Error
			if !errors.As(err, &typed) || typed.OutcomeUnknown != tc.unknown {
				t.Fatalf("rejection: %v; want unknown=%t", err, tc.unknown)
			}
			if typed.Code != tc.wantCode || typed.Message != tc.wantMsg {
				t.Fatalf("got code=%q message=%q; want code=%q message=%q", typed.Code, typed.Message, tc.wantCode, tc.wantMsg)
			}
			if _, known := s.Autocommit(); known {
				t.Fatal("lost session state reported as known")
			}
			if _, err = s.Execute(context.Background(), "SELECT 2"); err == nil {
				t.Fatal("lost session reused")
			}
			if connects.Load() != 1 {
				t.Fatal("SDK retried")
			}
		})
	}
}
