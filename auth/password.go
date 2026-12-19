package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"runtime"
	"strings"

	"golang.org/x/crypto/argon2"
)

// Default argon2id cost: the OWASP-recommended minimum configuration
// (19 MiB memory, 2 iterations, 1 lane). The library default most tutorials
// use (64 MiB) is stronger per hash, but on a small instance a handful of
// simultaneous logins would exhaust RAM, which is a denial of service by
// itself. Memory-hardness is the point of argon2; this is the budget we can afford.
const (
	defaultMemoryKiB = 19 * 1024
	defaultTime      = 2
	defaultThreads   = 1
	saltLen          = 16
	keyLen           = 32

	// Upper bounds on parameters read back from a stored hash. A hash comes
	// from our own database, so this is paranoia, but argon2 allocates `m`
	// KiB up front and a corrupted row must not be able to allocate gigabytes.
	maxMemoryKiB = 256 * 1024
	maxTime      = 10
	maxThreads   = 8
)

var errMalformedHash = errors.New("auth: malformed password hash")

// Hasher hashes and verifies passwords with argon2id.
//
// A hash costs ~20-60 ms of CPU and 19 MiB of memory. Without a bound, N
// concurrent logins would allocate N*19 MiB; the semaphore caps that.
type Hasher struct {
	m, t uint32
	p    uint8
	sem  chan struct{}
}

// NewHasher uses the default cost. concurrency <= 0 means "number of CPUs".
func NewHasher(concurrency int) *Hasher {
	return NewHasherWithParams(defaultMemoryKiB, defaultTime, defaultThreads, concurrency)
}

// NewHasherWithParams is for tests (cheap hashes) and for tuning.
func NewHasherWithParams(memoryKiB, timeCost uint32, threads uint8, concurrency int) *Hasher {
	if concurrency <= 0 {
		concurrency = runtime.NumCPU()
	}
	return &Hasher{m: memoryKiB, t: timeCost, p: threads, sem: make(chan struct{}, concurrency)}
}

func (h *Hasher) acquire(ctx context.Context) error {
	select {
	case h.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ErrBusy
	}
}

func (h *Hasher) release() { <-h.sem }

// Hash returns an encoded hash:
//
//	$argon2id$v=19$m=19456,t=2,p=1$<salt>$<hash>
//
// The parameters travel WITH the hash, so raising the cost later does not
// invalidate old hashes: Verify reads the parameters back out of each one.
func (h *Hasher) Hash(ctx context.Context, password string) (string, error) {
	if err := h.acquire(ctx); err != nil {
		return "", err
	}
	defer h.release()

	salt := make([]byte, saltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("auth: salt: %w", err)
	}
	key := argon2.IDKey([]byte(password), salt, h.t, h.m, h.p, keyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, h.m, h.t, h.p,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(key)), nil
}

// Verify reports whether password matches encoded. A malformed encoded hash
// is an error (and never a match).
func (h *Hasher) Verify(ctx context.Context, password, encoded string) (bool, error) {
	m, t, p, salt, want, err := parseHash(encoded)
	if err != nil {
		return false, err
	}
	if err := h.acquire(ctx); err != nil {
		return false, err
	}
	defer h.release()

	got := argon2.IDKey([]byte(password), salt, t, m, p, uint32(len(want)))
	// Constant time: == on byte slices stops at the first difference, and
	// that timing difference leaks how much of a guess was right.
	return subtle.ConstantTimeCompare(got, want) == 1, nil
}

func parseHash(encoded string) (m, t uint32, p uint8, salt, key []byte, err error) {
	parts := strings.Split(encoded, "$")
	// "", "argon2id", "v=19", "m=..,t=..,p=..", salt, key
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" {
		return 0, 0, 0, nil, nil, errMalformedHash
	}
	var version int
	if _, err := fmt.Sscanf(parts[2], "v=%d", &version); err != nil || version != argon2.Version {
		return 0, 0, 0, nil, nil, errMalformedHash
	}
	var threads uint32
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &m, &t, &threads); err != nil {
		return 0, 0, 0, nil, nil, errMalformedHash
	}
	if m == 0 || m > maxMemoryKiB || t == 0 || t > maxTime || threads == 0 || threads > maxThreads {
		return 0, 0, 0, nil, nil, errMalformedHash
	}
	p = uint8(threads)
	salt, err1 := base64.RawStdEncoding.DecodeString(parts[4])
	key, err2 := base64.RawStdEncoding.DecodeString(parts[5])
	if err1 != nil || err2 != nil || len(salt) < 8 || len(key) < 16 {
		return 0, 0, 0, nil, nil, errMalformedHash
	}
	return m, t, p, salt, key, nil
}
