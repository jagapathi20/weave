package meta

import (
	"errors"
	"testing"
	"time"
)

// Every combination of who the user is (owner / collaborator read / collaborator
// write / stranger) and the document's link setting, against the ONE rule:
// effective access = best of (own role, link). Written as a table of the rule
// itself, not of expected outputs, so a wrong cell cannot hide in a long list.
func TestAccessForTakesTheBestOfRoleAndLink(t *testing.T) {
	s := testStore(t)
	owner := mustUser(t, s, "owner@example.com")
	rd := mustUser(t, s, "reader@example.com")
	wr := mustUser(t, s, "writer@example.com")
	stranger := mustUser(t, s, "stranger@example.com")
	mustDoc(t, s, "doc", owner.ID)
	if err := s.AddCollaborator(ctx, "doc", rd.ID, LevelRead, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.AddCollaborator(ctx, "doc", wr.ID, LevelWrite, nil); err != nil {
		t.Fatal(err)
	}

	role := map[string]Access{owner.ID: AccessOwner, rd.ID: AccessRead, wr.ID: AccessWrite, stranger.ID: AccessNone}
	for _, link := range []Access{AccessNone, AccessRead, AccessWrite} {
		if err := s.SetLinkAccess(ctx, "doc", link); err != nil {
			t.Fatal(err)
		}
		for uid, own := range role {
			want := own
			if link.rank() > own.rank() {
				want = link
			}
			got, err := s.AccessFor(ctx, "doc", uid)
			if err != nil || got != want {
				t.Errorf("user with role %q, link %q: AccessFor = %q (%v), want %q", own, link, got, err, want)
			}
		}
	}
}

func TestAccessForUnknownDocumentAndUser(t *testing.T) {
	s := testStore(t)
	owner := mustUser(t, s, "owner@example.com")
	mustDoc(t, s, "doc", owner.ID)
	if _, err := s.AccessFor(ctx, "nope", owner.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown document: %v, want ErrNotFound", err)
	}
	// a well-formed user id that does not exist is just a stranger
	s.SetLinkAccess(ctx, "doc", AccessRead)
	if got, err := s.AccessFor(ctx, "doc", "00000000-0000-4000-8000-0000000000aa"); err != nil || got != AccessRead {
		t.Fatalf("unknown user with link read: %q %v", got, err)
	}
	if _, err := s.AccessFor(ctx, "doc", "not-a-uuid"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("malformed user id: %v, want ErrInvalid", err)
	}
}

func TestMaxAccessProperties(t *testing.T) {
	all := []Access{"", AccessNone, AccessRead, AccessWrite, AccessOwner, "admin", "WRITE"}
	for _, a := range all {
		for _, b := range all {
			m := MaxAccess(a, b)
			if m != MaxAccess(b, a) && !(m.rank() == MaxAccess(b, a).rank()) {
				t.Errorf("MaxAccess(%q,%q) is not commutative: %q vs %q", a, b, m, MaxAccess(b, a))
			}
			if m.rank() < a.rank() || m.rank() < b.rank() {
				t.Errorf("MaxAccess(%q,%q) = %q lowered access", a, b, m)
			}
			if m.rank() != a.rank() && m.rank() != b.rank() {
				t.Errorf("MaxAccess(%q,%q) = %q invented a level", a, b, m)
			}
			switch m {
			case AccessNone, AccessRead, AccessWrite, AccessOwner:
			default:
				t.Errorf("MaxAccess(%q,%q) = %q is not a valid level", a, b, m)
			}
		}
	}
	for _, junk := range []Access{"", "admin", "WRITE", "owner "} {
		if junk.CanRead() || junk.CanWrite() {
			t.Errorf("garbage access %q grants something", junk)
		}
	}
	if AccessNone.CanRead() || !AccessRead.CanRead() || AccessRead.CanWrite() || !AccessWrite.CanWrite() || !AccessOwner.CanWrite() {
		t.Error("CanRead/CanWrite table is wrong")
	}
}

func TestSetLinkAccess(t *testing.T) {
	s := testStore(t)
	owner := mustUser(t, s, "owner@example.com")
	d := mustDoc(t, s, "doc", owner.ID)
	if d.LinkAccess != AccessNone {
		t.Fatalf("new documents must be private, got %q", d.LinkAccess)
	}
	before := d.UpdatedAt
	time.Sleep(5 * time.Millisecond)
	for _, a := range []Access{AccessRead, AccessWrite, AccessNone} {
		if err := s.SetLinkAccess(ctx, "doc", a); err != nil {
			t.Fatalf("%q: %v", a, err)
		}
		got, _ := s.GetDocument(ctx, "doc")
		if got.LinkAccess != a {
			t.Fatalf("stored %q, want %q", got.LinkAccess, a)
		}
	}
	if got, _ := s.GetDocument(ctx, "doc"); !got.UpdatedAt.After(before) {
		t.Error("updated_at was not bumped")
	}
	for _, bad := range []Access{AccessOwner, "admin", "", "READ"} {
		if err := s.SetLinkAccess(ctx, "doc", bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("SetLinkAccess(%q) = %v, want ErrInvalid (a link must never grant owner)", bad, err)
		}
	}
	if err := s.SetLinkAccess(ctx, "missing", AccessRead); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown document: %v", err)
	}
}

// Defence in depth: even a bug (or a hand-written UPDATE) cannot store a
// link level the code does not understand.
func TestLinkAccessCheckConstraint(t *testing.T) {
	s := testStore(t)
	owner := mustUser(t, s, "owner@example.com")
	mustDoc(t, s, "doc", owner.ID)
	for _, bad := range []string{"owner", "admin", "", "Read"} {
		if _, err := s.pool.Exec(ctx, `UPDATE documents SET link_access = $1 WHERE id = 'doc'`, bad); err == nil {
			t.Errorf("the database accepted link_access %q", bad)
		}
	}
}

func TestListCollaboratorDetails(t *testing.T) {
	s := testStore(t)
	owner := mustUser(t, s, "owner@example.com")
	a, _ := s.CreateUser(ctx, "a@example.com", "Alice")
	b, _ := s.CreateUser(ctx, "b@example.com", "Bob")
	mustDoc(t, s, "doc", owner.ID)
	if got, err := s.ListCollaboratorDetails(ctx, "doc"); err != nil || len(got) != 0 {
		t.Fatalf("empty: %v %v", got, err)
	}
	s.AddCollaborator(ctx, "doc", a.ID, LevelRead, nil)
	time.Sleep(5 * time.Millisecond)
	s.AddCollaborator(ctx, "doc", b.ID, LevelWrite, nil)
	got, err := s.ListCollaboratorDetails(ctx, "doc")
	if err != nil || len(got) != 2 {
		t.Fatalf("%v %v", got, err)
	}
	if got[0].Email != "a@example.com" || got[0].DisplayName != "Alice" || got[0].Level != LevelRead || got[0].UserID != a.ID ||
		got[1].Email != "b@example.com" || got[1].Level != LevelWrite {
		t.Fatalf("details = %+v", got)
	}
}

// Listing shows what you OWN or were ADDED to. A document that is merely
// link-shared is reachable by id but must not appear in everyone's list.
func TestListAccessibleExcludesLinkOnlyDocuments(t *testing.T) {
	s := testStore(t)
	owner := mustUser(t, s, "owner@example.com")
	other := mustUser(t, s, "other@example.com")
	mustDoc(t, s, "public-doc", owner.ID)
	s.SetLinkAccess(ctx, "public-doc", AccessWrite)
	mustDoc(t, s, "mine", other.ID)

	got, err := s.ListAccessible(ctx, other.ID)
	if err != nil || len(got) != 1 || got[0].ID != "mine" {
		t.Fatalf("other's list = %+v %v, want only their own document", got, err)
	}
	mine, _ := s.ListAccessible(ctx, owner.ID)
	if len(mine) != 1 || mine[0].LinkAccess != AccessWrite || mine[0].Access != AccessOwner {
		t.Fatalf("owner's list = %+v", mine)
	}
}
