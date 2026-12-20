package auth

import "errors"

// EventNames is the complete, fixed set of events the Service reports through
// Config.OnEvent. They become metric label values, so the set must stay
// bounded: never build a name from user input.
var EventNames = []string{
	"register_ok", "register_failed", "register_rate_limited",
	"login_ok", "login_failed", "login_rate_limited",
	"guest_ok", "guest_failed", "guest_rate_limited",
	"refresh_ok", "refresh_invalid", "refresh_reuse", "refresh_race", "refresh_failed",
	"ticket_issue_ok", "ticket_issue_failed", "ticket_issue_rate_limited",
	"ticket_redeem_ok", "ticket_redeem_failed",
}

// emit reports one event. Keeping metrics out of this package (a callback,
// not an import of obs) keeps auth usable and testable on its own.
func (s *Service) emit(event string) { s.cfg.OnEvent(event) }

// eventFor names the result of an operation: "<op>_ok", "<op>_rate_limited"
// or "<op>_failed".
func eventFor(op string, err error) string {
	var rl *RateLimitedError
	switch {
	case err == nil:
		return op + "_ok"
	case errors.As(err, &rl):
		return op + "_rate_limited"
	default:
		return op + "_failed"
	}
}
