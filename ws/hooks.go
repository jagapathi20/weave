package ws

import (
	"context"
	"log/slog"

	"github.com/jagapathi20/weave/crdt"
)

// afterSaveStore decorates a SnapshotStore: every time a snapshot has been
// saved successfully, it calls hook(docID). The hook is for side effects that
// follow a durable save, such as recording "content saved at" in the metadata
// database.
//
// A failing hook is logged and IGNORED: the snapshot is already durable, so a
// metadata hiccup must never make a flush look like it failed (which would
// make the hub retry and re-upload for no reason).
type afterSaveStore struct {
	SnapshotStore // Load and anything else pass straight through
	hook          func(ctx context.Context, docID string) error
}

func WithAfterSave(s SnapshotStore, hook func(ctx context.Context, docID string) error) SnapshotStore {
	return afterSaveStore{SnapshotStore: s, hook: hook}
}

func (s afterSaveStore) Save(ctx context.Context, docID string, ops []crdt.InsertOp, deleted []crdt.ID) error {
	if err := s.SnapshotStore.Save(ctx, docID, ops, deleted); err != nil {
		return err
	}
	if err := s.hook(ctx, docID); err != nil {
		warnLimited(slog.Default(), "after_save_hook", "after-save hook failed (ignored)", "doc", docID, "err", err)
	}
	return nil
}
