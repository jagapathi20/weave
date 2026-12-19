package meta

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests need a real Postgres:
//
//	PG_TEST_URL='postgres://user:pass@localhost:5432/dbname' go test ./meta
//
// Every test gets its own throw-away schema inside that database, so tests
// are isolated from each other and from any real data, and nothing is left behind.
func bareStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("PG_TEST_URL")
	if url == "" {
		t.Skip("set PG_TEST_URL to run Postgres tests")
	}
	ctx := context.Background()

	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Ping(ctx); err != nil {
		admin.Close()
		t.Fatalf("PG_TEST_URL is set but Postgres is unreachable: %v", err)
	}
	schema := fmt.Sprintf("t_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // runs AFTER the store is closed (cleanups run last-in first-out)
		admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})

	s, err := Open(ctx, url, WithSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func testStore(t *testing.T) *Store {
	t.Helper()
	s := bareStore(t)
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func mustUser(t *testing.T, s *Store, email string) User {
	t.Helper()
	u, err := s.CreateUser(context.Background(), email, "")
	if err != nil {
		t.Fatalf("create user %s: %v", email, err)
	}
	return u
}

func mustDoc(t *testing.T, s *Store, id, owner string) Document {
	t.Helper()
	d, err := s.CreateDocument(context.Background(), id, owner, "")
	if err != nil {
		t.Fatalf("create document %s: %v", id, err)
	}
	return d
}

func countRows(t *testing.T, s *Store, table string) int {
	t.Helper()
	var n int
	if err := s.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

const unknownUUID = "00000000-0000-0000-0000-000000000001"

// ---- migrations --------------------------------------------------------------

func TestMigrateIsIdempotent(t *testing.T) {
	s := testStore(t)
	want, _ := loadMigrations()
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if got := countRows(t, s, "schema_migrations"); got != len(want) {
		t.Fatalf("schema_migrations has %d rows, want %d", got, len(want))
	}
}

// Several instances starting together must not collide.
func TestMigrateConcurrently(t *testing.T) {
	s := bareStore(t)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- s.Migrate(context.Background()) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Migrate: %v", err)
		}
	}
	want, _ := loadMigrations()
	if got := countRows(t, s, "schema_migrations"); got != len(want) {
		t.Fatalf("schema_migrations has %d rows, want %d (a migration ran twice or not at all)", got, len(want))
	}
}

// A migration that fails half way must leave no trace at all.
func TestFailedMigrationRollsBackCompletely(t *testing.T) {
	s := bareStore(t)
	migs := []migration{
		{version: 1, name: "0001_ok", sql: "CREATE TABLE ok_table (id INT);"},
		{version: 2, name: "0002_bad", sql: "CREATE TABLE half_done (id INT); SELECT 1/0;"},
	}
	if err := s.migrate(context.Background(), migs); err == nil {
		t.Fatal("expected the failing migration to return an error")
	}

	exists := func(table string) bool {
		var reg *string
		s.pool.QueryRow(context.Background(), "SELECT to_regclass($1)::text", table).Scan(&reg)
		return reg != nil
	}
	if !exists("ok_table") {
		t.Fatal("migration 1 should have been applied and kept")
	}
	if exists("half_done") {
		t.Fatal("migration 2 left a half-created table behind: it was not rolled back")
	}
	if n := countRows(t, s, "schema_migrations"); n != 1 {
		t.Fatalf("schema_migrations has %d rows, want only version 1", n)
	}
}

// ---- users -------------------------------------------------------------------

func TestUsers(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()

	u, err := s.CreateUser(ctx, "  Ada@Example.com ", " Ada ")
	if err != nil {
		t.Fatal(err)
	}
	if u.Email != "Ada@Example.com" || u.DisplayName != "Ada" || u.ID == "" || u.CreatedAt.IsZero() {
		t.Fatalf("unexpected user: %+v", u)
	}

	if _, err := s.CreateUser(ctx, "ADA@example.COM", ""); !errors.Is(err, ErrConflict) {
		t.Fatalf("same email, different case: err = %v, want ErrConflict", err)
	}
	got, err := s.GetUserByEmail(ctx, "ada@EXAMPLE.com")
	if err != nil || got.ID != u.ID {
		t.Fatalf("GetUserByEmail ignoring case: %+v, %v", got, err)
	}
	if got, err := s.GetUser(ctx, u.ID); err != nil || got.Email != u.Email {
		t.Fatalf("GetUser: %+v, %v", got, err)
	}

	for _, bad := range []string{"", "  ", "noatsign", "@x.com", strings.Repeat("a", 250) + "@x.com"} {
		if _, err := s.CreateUser(ctx, bad, ""); !errors.Is(err, ErrInvalid) {
			t.Errorf("email %q: err = %v, want ErrInvalid", bad, err)
		}
	}
	if _, err := s.GetUser(ctx, unknownUUID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown user: err = %v, want ErrNotFound", err)
	}
	if _, err := s.GetUser(ctx, "not-a-uuid"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("malformed id: err = %v, want ErrInvalid", err)
	}
	if _, err := s.GetUserByEmail(ctx, "nobody@example.com"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown email: err = %v, want ErrNotFound", err)
	}
}

// ---- documents ---------------------------------------------------------------

func TestCreateAndGetDocument(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	owner := mustUser(t, s, "o@example.com")

	d, err := s.CreateDocument(ctx, "notes-1", owner.ID, " My notes ")
	if err != nil {
		t.Fatal(err)
	}
	if d.ID != "notes-1" || d.OwnerID != owner.ID || d.Title != "My notes" {
		t.Fatalf("unexpected document: %+v", d)
	}
	if d.Settings == nil || len(d.Settings) != 0 {
		t.Fatalf("new document should have empty (non-nil) settings, got %#v", d.Settings)
	}
	if d.ContentSavedAt != nil {
		t.Fatal("ContentSavedAt must be nil before the first flush")
	}
	if got, err := s.GetDocument(ctx, "notes-1"); err != nil || got.ID != d.ID {
		t.Fatalf("GetDocument: %+v, %v", got, err)
	}

	if _, err := s.CreateDocument(ctx, "notes-1", owner.ID, ""); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate id: err = %v, want ErrConflict", err)
	}
	if _, err := s.CreateDocument(ctx, "other", unknownUUID, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown owner: err = %v, want ErrNotFound", err)
	}
	for _, bad := range []string{"", "bad id", "a/b", "a:b", "héllo", strings.Repeat("x", 65)} {
		if _, err := s.CreateDocument(ctx, bad, owner.ID, ""); !errors.Is(err, ErrInvalid) {
			t.Errorf("document id %q: err = %v, want ErrInvalid", bad, err)
		}
	}
	if _, err := s.CreateDocument(ctx, "long-title", owner.ID, strings.Repeat("t", 201)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("long title: err = %v, want ErrInvalid", err)
	}
	if _, err := s.GetDocument(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown document: err = %v, want ErrNotFound", err)
	}
}

func TestUpdateSettingsMergesShallowly(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	owner := mustUser(t, s, "o@example.com")
	d := mustDoc(t, s, "d", owner.ID)

	got, err := s.UpdateSettings(ctx, "d", map[string]any{"language": "go", "tabSize": 4})
	if err != nil {
		t.Fatal(err)
	}
	if got["language"] != "go" || got["tabSize"] != float64(4) {
		t.Fatalf("settings = %#v", got)
	}

	got, _ = s.UpdateSettings(ctx, "d", map[string]any{"tabSize": 8, "theme": "dark"})
	if got["language"] != "go" || got["tabSize"] != float64(8) || got["theme"] != "dark" {
		t.Fatalf("merge lost or kept the wrong keys: %#v", got)
	}

	// Shallow: a nested object is REPLACED, not merged.
	s.UpdateSettings(ctx, "d", map[string]any{"editor": map[string]any{"a": 1, "b": 2}})
	got, _ = s.UpdateSettings(ctx, "d", map[string]any{"editor": map[string]any{"a": 9}})
	editor := got["editor"].(map[string]any)
	if len(editor) != 1 || editor["a"] != float64(9) {
		t.Fatalf("nested object should be replaced, got %#v", editor)
	}

	// A nil patch is a harmless no-op (but still counts as a change to the row).
	if _, err := s.UpdateSettings(ctx, "d", nil); err != nil {
		t.Fatal(err)
	}

	after, _ := s.GetDocument(ctx, "d")
	if !after.UpdatedAt.After(d.UpdatedAt) {
		t.Fatal("updated_at should move forward when settings change")
	}
	if _, err := s.UpdateSettings(ctx, "missing", map[string]any{"a": 1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown document: err = %v, want ErrNotFound", err)
	}
	huge := map[string]any{"blob": strings.Repeat("x", 17000)}
	if _, err := s.UpdateSettings(ctx, "d", huge); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized settings: err = %v, want ErrInvalid (16 KiB limit)", err)
	}
}

func TestTouchContentSaved(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	owner := mustUser(t, s, "o@example.com")
	mustDoc(t, s, "d", owner.ID)

	before := time.Now().Add(-5 * time.Second)
	if err := s.TouchContentSaved(ctx, "d"); err != nil {
		t.Fatal(err)
	}
	got, _ := s.GetDocument(ctx, "d")
	if got.ContentSavedAt == nil || got.ContentSavedAt.Before(before) {
		t.Fatalf("ContentSavedAt = %v, want a recent time", got.ContentSavedAt)
	}
	// A document without a metadata row must NOT make a flush fail.
	if err := s.TouchContentSaved(ctx, "no-metadata-row"); err != nil {
		t.Fatalf("touching an unregistered document must be a no-op, got %v", err)
	}
}

// ---- collaborators and access --------------------------------------------------

func TestCollaborators(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	owner := mustUser(t, s, "owner@example.com")
	bob := mustUser(t, s, "bob@example.com")
	mustDoc(t, s, "d", owner.ID)

	if err := s.AddCollaborator(ctx, "d", bob.ID, LevelRead, nil); err != nil {
		t.Fatal(err)
	}
	list, err := s.ListCollaborators(ctx, "d")
	if err != nil || len(list) != 1 || list[0].UserID != bob.ID || list[0].Level != LevelRead || len(list[0].Permissions) != 0 {
		t.Fatalf("list = %+v, err = %v", list, err)
	}

	// Adding again CHANGES the level and replaces the permissions; no second row.
	if err := s.AddCollaborator(ctx, "d", bob.ID, LevelWrite, map[string]any{"export": false}); err != nil {
		t.Fatal(err)
	}
	list, _ = s.ListCollaborators(ctx, "d")
	if len(list) != 1 || list[0].Level != LevelWrite || list[0].Permissions["export"] != false {
		t.Fatalf("after upsert: %+v", list)
	}

	if err := s.AddCollaborator(ctx, "d", owner.ID, LevelWrite, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("adding the owner: err = %v, want ErrInvalid", err)
	}
	if err := s.AddCollaborator(ctx, "missing", bob.ID, LevelRead, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown document: err = %v, want ErrNotFound", err)
	}
	if err := s.AddCollaborator(ctx, "d", unknownUUID, LevelRead, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown user: err = %v, want ErrNotFound", err)
	}
	if err := s.AddCollaborator(ctx, "d", bob.ID, Level("admin"), nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown level: err = %v, want ErrInvalid", err)
	}

	if err := s.RemoveCollaborator(ctx, "d", bob.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveCollaborator(ctx, "d", bob.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("removing twice: err = %v, want ErrNotFound", err)
	}
	if list, err := s.ListCollaborators(ctx, "d"); err != nil || len(list) != 0 {
		t.Fatalf("list after remove = %+v, %v", list, err)
	}
}

func TestConcurrentAddCollaboratorSameUser(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	owner := mustUser(t, s, "owner@example.com")
	bob := mustUser(t, s, "bob@example.com")
	mustDoc(t, s, "d", owner.ID)

	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			level := LevelRead
			if i%2 == 0 {
				level = LevelWrite
			}
			errs <- s.AddCollaborator(ctx, "d", bob.ID, level, nil)
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent upsert failed: %v", err)
		}
	}
	if n := countRows(t, s, "document_collaborators"); n != 1 {
		t.Fatalf("%d collaborator rows, want exactly 1", n)
	}
}

func TestAccessFor(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	owner := mustUser(t, s, "owner@example.com")
	writer := mustUser(t, s, "writer@example.com")
	reader := mustUser(t, s, "reader@example.com")
	stranger := mustUser(t, s, "stranger@example.com")
	mustDoc(t, s, "d", owner.ID)
	s.AddCollaborator(ctx, "d", writer.ID, LevelWrite, nil)
	s.AddCollaborator(ctx, "d", reader.ID, LevelRead, nil)

	cases := []struct {
		name        string
		user        string
		want        Access
		read, write bool
	}{
		{"owner", owner.ID, AccessOwner, true, true},
		{"writer", writer.ID, AccessWrite, true, true},
		{"reader", reader.ID, AccessRead, true, false},
		{"stranger", stranger.ID, AccessNone, false, false},
		{"unknown user id", unknownUUID, AccessNone, false, false},
	}
	for _, c := range cases {
		got, err := s.AccessFor(ctx, "d", c.user)
		if err != nil || got != c.want {
			t.Errorf("%s: access = %q, err = %v, want %q", c.name, got, err, c.want)
			continue
		}
		if got.CanRead() != c.read || got.CanWrite() != c.write {
			t.Errorf("%s: CanRead=%v CanWrite=%v, want %v/%v", c.name, got.CanRead(), got.CanWrite(), c.read, c.write)
		}
	}
	if _, err := s.AccessFor(ctx, "missing", owner.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown document: err = %v, want ErrNotFound", err)
	}

	// Changes apply immediately: demote the writer, then remove them.
	s.AddCollaborator(ctx, "d", writer.ID, LevelRead, nil)
	if a, _ := s.AccessFor(ctx, "d", writer.ID); a != AccessRead {
		t.Fatalf("after demotion: %q", a)
	}
	s.RemoveCollaborator(ctx, "d", writer.ID)
	if a, _ := s.AccessFor(ctx, "d", writer.ID); a != AccessNone {
		t.Fatalf("after removal: %q", a)
	}
}

func TestListAccessible(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	alice := mustUser(t, s, "alice@example.com")
	bob := mustUser(t, s, "bob@example.com")
	mustDoc(t, s, "a1", alice.ID)
	mustDoc(t, s, "a2", alice.ID)
	mustDoc(t, s, "b1", bob.ID)
	s.AddCollaborator(ctx, "b1", alice.ID, LevelRead, nil)
	s.UpdateSettings(ctx, "a1", map[string]any{"touched": true}) // makes a1 the most recently changed

	got, err := s.ListAccessible(ctx, alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	var summary []string
	for _, d := range got {
		summary = append(summary, d.ID+":"+string(d.Access))
	}
	if len(got) != 3 || got[0].ID != "a1" {
		t.Fatalf("alice sees %v, want 3 documents with a1 first", summary)
	}
	access := map[string]Access{}
	for _, d := range got {
		access[d.ID] = d.Access
	}
	if access["a1"] != AccessOwner || access["a2"] != AccessOwner || access["b1"] != AccessRead {
		t.Fatalf("access levels = %v", access)
	}

	bobs, _ := s.ListAccessible(ctx, bob.ID)
	if len(bobs) != 1 || bobs[0].ID != "b1" || bobs[0].Access != AccessOwner {
		t.Fatalf("bob sees %+v, want only b1 as owner", bobs)
	}
	if none, err := s.ListAccessible(ctx, unknownUUID); err != nil || len(none) != 0 {
		t.Fatalf("unknown user: %v, %v", none, err)
	}
}

func TestCascadeAndRestrict(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	owner := mustUser(t, s, "owner@example.com")
	bob := mustUser(t, s, "bob@example.com")
	mustDoc(t, s, "d", owner.ID)
	s.AddCollaborator(ctx, "d", bob.ID, LevelWrite, nil)

	// A user who still owns documents cannot be deleted (ON DELETE RESTRICT).
	if _, err := s.pool.Exec(ctx, `DELETE FROM users WHERE id = $1::uuid`, owner.ID); err == nil {
		t.Fatal("deleting an owner with documents must be refused")
	}
	// Deleting a collaborator user removes their access rows (CASCADE).
	if _, err := s.pool.Exec(ctx, `DELETE FROM users WHERE id = $1::uuid`, bob.ID); err != nil {
		t.Fatal(err)
	}
	if list, _ := s.ListCollaborators(ctx, "d"); len(list) != 0 {
		t.Fatalf("collaborator rows survived their user: %+v", list)
	}

	// Deleting a document removes its collaborators (CASCADE).
	carol := mustUser(t, s, "carol@example.com")
	s.AddCollaborator(ctx, "d", carol.ID, LevelRead, nil)
	if err := s.DeleteDocument(ctx, "d"); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, s, "document_collaborators"); n != 0 {
		t.Fatalf("%d collaborator rows survived their document", n)
	}
	if err := s.DeleteDocument(ctx, "d"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleting twice: err = %v, want ErrNotFound", err)
	}
}
