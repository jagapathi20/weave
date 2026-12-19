package ws

import (
	"context"

	"github.com/jagapathi20/weave/meta"
)

// Authorizer answers the authorization question: what may this user do with
// this document RIGHT NOW? *meta.Store implements it (one indexed query).
// meta.ErrNotFound means the document does not exist.
type Authorizer interface {
	AccessFor(ctx context.Context, docID, userID string) (meta.Access, error)
}
