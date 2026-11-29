package tianasqlite

import (
	"fmt"
	"io"
)

// Error describes a driver, transport, or protocol error. For Hrana protocol
// errors, Code and Message preserve the raw values returned by the server.
// OutcomeUnknown means the server may have executed the operation; retrying a
// write may duplicate its effects.
// False does not imply no side effects: SQLite errors can retain partial writes.
// BATON_INVALID from a complete HTTP rejection means no pipeline operation ran,
// but the session is unusable and its previous transaction cannot be continued.
type Error struct {
	Code           string
	Message        string
	OutcomeUnknown bool
	RequestID      string
	cause          error
}

func (e *Error) Error() string {
	if e == nil {
		return "tiana sqlite: error"
	}
	var detail string
	switch {
	case e.Code != "" && e.Message != "":
		detail = e.Code + ": " + e.Message
	case e.Code != "":
		detail = e.Code
	case e.Message != "":
		detail = e.Message
	default:
		detail = "error"
	}
	if e.OutcomeUnknown {
		return "tiana sqlite: " + detail + " (outcome unknown; do not replay)"
	}
	return "tiana sqlite: " + detail
}
func (e *Error) Unwrap() error             { return e.cause }
func (e Error) Format(s fmt.State, _ rune) { _, _ = io.WriteString(s, e.Error()) }
func failure(code string, unknown bool, cause error) *Error {
	return &Error{Code: code, OutcomeUnknown: unknown, cause: cause}
}
func protocolFailure(wireErr *wireError, fallbackCode string, unknown bool) *Error {
	code := wireErr.Code
	msg := wireErr.Message
	if code == "" && msg == "" {
		code = fallbackCode
	}
	return &Error{Code: code, Message: msg, OutcomeUnknown: unknown}
}
func chainErrors(errs []*Error) *Error {
	if len(errs) == 0 {
		return nil
	}
	for i := 0; i < len(errs)-1; i++ {
		errs[i].cause = errs[i+1]
	}
	return errs[0]
}
func sqlFailure(wireErr *wireError) *Error {
	diagnosed := protocolFailure(wireErr, "SQL_ERROR", true)
	switch diagnosed.Code {
	case "SQLITE_ERROR", "SQLITE_UNKNOWN", "SQLITE_BUSY", "SQLITE_LOCKED", "SQLITE_CONSTRAINT",
		"SQLITE_READONLY", "SQLITE_MISMATCH", "SQLITE_RANGE", "SQLITE_TOOBIG", "SQLITE_FULL",
		"SQLITE_ABORT", "SQLITE_INTERRUPT", "SQLITE_AUTH", "SQLITE_PERM", "ARGS_INVALID",
		"ARGS_BOTH_POSITIONAL_AND_NAMED", "SQL_NO_STATEMENT", "SQL_MANY_STATEMENTS", "SQL_PARSE_ERROR":
		diagnosed.OutcomeUnknown = false
	}
	return diagnosed
}
