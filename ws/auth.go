package ws

import (
	"context"

	"github.com/jagapathi20/weave/auth"
)

// Authenticator is what the WebSocket layer needs from authentication, and
// nothing more. *auth.Service implements it. Keeping it an interface means ws
// tests can run with a tiny fake, and the transport never learns how tokens work.
type Authenticator interface {
	// VerifyAccess checks an access token (Authorization header, or a
	// re-auth message). Stateless: no I/O.
	VerifyAccess(token string) (auth.Identity, error)
	// RedeemTicket consumes a single-use ticket (the ?ticket= query parameter).
	// auth.ErrInvalidToken means "refuse the caller"; any other error means
	// the ticket store is unreachable ("try again later").
	RedeemTicket(ctx context.Context, ticket string) (auth.Identity, error)
}
