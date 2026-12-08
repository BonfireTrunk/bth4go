package adminhttp

// Role defines what an authenticated user may do in the admin HTTP API.
type Role string

const (
	// RoleAdmin grants read access to all endpoints and write access to tasks, queues, and schedules.
	RoleAdmin Role = "ADMIN"
	// RoleOperator is an alias for RoleAdmin.
	RoleOperator Role = RoleAdmin
	// RoleViewer grants read access to all endpoints and sign-out; all other mutations return 403.
	RoleViewer Role = "VIEWER"
)

// String returns the canonical uppercase role name sent over the wire ("ADMIN" or "VIEWER").
func (r Role) String() string {
	return string(r)
}

func (r Role) valid() bool {
	return r == RoleAdmin || r == RoleViewer
}

type httpError struct {
	status int
	msg    string
	code   string
}

func (e *httpError) Error() string {
	return e.msg
}

func newHTTPError(status int, msg string) *httpError {
	return &httpError{status: status, msg: msg}
}

func newCodedHTTPError(status int, msg, code string) *httpError {
	return &httpError{status: status, msg: msg, code: code}
}
