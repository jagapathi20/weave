package auth

import (
	"context"
	"strings"
	"testing"
	"time"
)

// Cheap parameters keep the suite fast; the production cost is only a constant.
func testHasher() *Hasher { return NewHasherWithParams(8, 1, 1, 4) }

func TestHashVerifyRoundTrip(t *testing.T) {
	h, ctx := testHasher(), context.Background()
	for _, pw := range []string{"correct horse", "pässwörd-日本語", strings.Repeat("x", 128), "  spaces  "} {
		enc, err := h.Hash(ctx, pw)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(enc, "$argon2id$v=19$m=8,t=1,p=1$") {
			t.Fatalf("unexpected encoding %q", enc)
		}
		if strings.Contains(enc, pw) {
			t.Fatal("the hash contains the password")
		}
		ok, err := h.Verify(ctx, pw, enc)
		if err != nil || !ok {
			t.Fatalf("Verify(correct) = %v, %v", ok, err)
		}
		for _, wrong := range []string{pw + "x", pw[:len(pw)-1], strings.ToUpper(pw) + "!", ""} {
			if ok, _ := h.Verify(ctx, wrong, enc); ok {
				t.Fatalf("wrong password %q accepted", wrong)
			}
		}
	}
}

func TestHashesAreSalted(t *testing.T) {
	h, ctx := testHasher(), context.Background()
	a, _ := h.Hash(ctx, "same password")
	b, _ := h.Hash(ctx, "same password")
	if a == b {
		t.Fatal("two hashes of one password are identical: the salt is not random")
	}
}

// Parameters are read back out of each hash, so changing the cost later does
// not lock existing users out.
func TestVerifyUsesTheHashsOwnParameters(t *testing.T) {
	ctx := context.Background()
	old := NewHasherWithParams(8, 1, 1, 2)
	enc, _ := old.Hash(ctx, "pw-pw-pw-pw")
	newer := NewHasherWithParams(64, 3, 2, 2) // different cost
	if ok, err := newer.Verify(ctx, "pw-pw-pw-pw", enc); err != nil || !ok {
		t.Fatalf("hash made with other parameters did not verify: %v %v", ok, err)
	}
}

func TestMalformedHashesNeverMatch(t *testing.T) {
	h, ctx := testHasher(), context.Background()
	good, _ := h.Hash(ctx, "pw-pw-pw-pw")
	parts := strings.Split(good, "$")
	cases := map[string]string{
		"empty":           "",
		"garbage":         "not a hash",
		"wrong algorithm": strings.Replace(good, "argon2id", "argon2i", 1),
		"bcrypt style":    "$2a$10$abcdefghijklmnopqrstuuABCDEFGHIJKLMNOPQRSTUVWXYZ012345",
		"missing parts":   "$argon2id$v=19$m=8,t=1,p=1$" + parts[4],
		"bad version":     strings.Replace(good, "v=19", "v=16", 1),
		"zero memory":     strings.Replace(good, "m=8", "m=0", 1),
		"huge memory":     strings.Replace(good, "m=8", "m=4294967295", 1), // would allocate ~4 TiB
		"huge time":       strings.Replace(good, "t=1", "t=4294967295", 1),
		"zero threads":    strings.Replace(good, "p=1", "p=0", 1),
		"bad salt b64":    "$argon2id$v=19$m=8,t=1,p=1$!!!$" + parts[5],
		"short key":       "$argon2id$v=19$m=8,t=1,p=1$" + parts[4] + "$AAAA",
	}
	for name, enc := range cases {
		ok, err := h.Verify(ctx, "pw-pw-pw-pw", enc)
		if ok || err == nil {
			t.Errorf("%s: Verify = %v, %v; want false + error", name, ok, err)
		}
	}
}

// With every slot taken, a caller must give up when ITS context ends (not
// queue forever) and be told "busy". This is the bound on memory use.
func TestHasherConcurrencyIsBounded(t *testing.T) {
	h := NewHasherWithParams(8, 1, 1, 1)
	h.sem <- struct{}{} // occupy the only slot
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := h.Hash(ctx, "pw-pw-pw-pw"); err != ErrBusy {
		t.Fatalf("Hash while saturated = %v, want ErrBusy", err)
	}
	enc, _ := NewHasherWithParams(8, 1, 1, 1).Hash(context.Background(), "pw-pw-pw-pw")
	ctx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	if _, err := h.Verify(ctx2, "pw-pw-pw-pw", enc); err != ErrBusy {
		t.Fatalf("Verify while saturated = %v, want ErrBusy", err)
	}
	<-h.sem
	if ok, err := h.Verify(context.Background(), "pw-pw-pw-pw", enc); err != nil || !ok {
		t.Fatalf("after release: %v %v", ok, err)
	}
}
