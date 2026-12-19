package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// TicketStore holds single-use WebSocket tickets.
//
// WHY tickets: a browser's WebSocket constructor cannot set an Authorization
// header, so the access token cannot ride on the upgrade request. Putting the
// access token in the URL instead would leak a REUSABLE credential into proxy
// and server logs. A ticket is the compromise: it may sit in a URL because it
// is worth nothing after one use or ~30 seconds, whichever comes first.
type TicketStore interface {
	// Put stores the ticket for ttl. Only a hash of it is kept.
	Put(ctx context.Context, ticket string, id Identity, ttl time.Duration) error
	// Take atomically returns AND deletes the ticket. Of any number of
	// concurrent Takes of one ticket, at most one gets ok == true.
	Take(ctx context.Context, ticket string) (id Identity, ok bool, err error)
}

func ticketKey(ticket string) string {
	sum := sha256.Sum256([]byte(ticket))
	return "weave:ticket:" + hex.EncodeToString(sum[:])
}

// ---- memory (single instance / tests) --------------------------------------

type memTicket struct {
	id      Identity
	expires time.Time
}

type MemoryTicketStore struct {
	mu  sync.Mutex
	m   map[string]memTicket
	now func() time.Time
	max int
}

// NewMemoryTicketStore: now may be nil (real clock). Tickets are only valid
// on the instance that issued them: with several instances use RedisTicketStore.
func NewMemoryTicketStore(now func() time.Time) *MemoryTicketStore {
	if now == nil {
		now = time.Now
	}
	return &MemoryTicketStore{m: map[string]memTicket{}, now: now, max: 10000}
}

func (s *MemoryTicketStore) Put(_ context.Context, ticket string, id Identity, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if len(s.m) >= s.max { // sweep expired entries; refuse if the map is still full
		for k, v := range s.m {
			if !v.expires.After(now) {
				delete(s.m, k)
			}
		}
		if len(s.m) >= s.max {
			return ErrBusy
		}
	}
	s.m[ticketKey(ticket)] = memTicket{id: id, expires: now.Add(ttl)}
	return nil
}

func (s *MemoryTicketStore) Take(_ context.Context, ticket string) (Identity, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := ticketKey(ticket)
	t, ok := s.m[k]
	if !ok {
		return Identity{}, false, nil
	}
	delete(s.m, k)
	if !t.expires.After(s.now()) {
		return Identity{}, false, nil
	}
	return t.id, true, nil
}

// ---- redis (several instances) ---------------------------------------------

// RedisTicketStore shares tickets between instances: the HTTP request that
// mints a ticket and the WebSocket upgrade that redeems it may be served by
// different instances behind the load balancer.
type RedisTicketStore struct{ rdb redis.Cmdable }

func NewRedisTicketStore(rdb redis.Cmdable) *RedisTicketStore { return &RedisTicketStore{rdb: rdb} }

func (s *RedisTicketStore) Put(ctx context.Context, ticket string, id Identity, ttl time.Duration) error {
	val := id.UserID + "|" + strconv.FormatInt(id.ExpiresAt.UnixMilli(), 10)
	return s.rdb.Set(ctx, ticketKey(ticket), val, ttl).Err()
}

// Take uses GETDEL: read and delete in ONE atomic Redis command (Redis >= 6.2;
// Upstash supports it). A separate GET then DEL would let two connections both
// read the ticket before either deleted it.
func (s *RedisTicketStore) Take(ctx context.Context, ticket string) (Identity, bool, error) {
	val, err := s.rdb.GetDel(ctx, ticketKey(ticket)).Result()
	if err == redis.Nil {
		return Identity{}, false, nil
	}
	if err != nil {
		return Identity{}, false, err
	}
	user, ms, ok := strings.Cut(val, "|")
	exp, perr := strconv.ParseInt(ms, 10, 64)
	if !ok || perr != nil || user == "" {
		return Identity{}, false, fmt.Errorf("auth: corrupt ticket value")
	}
	return Identity{UserID: user, ExpiresAt: time.UnixMilli(exp)}, true, nil
}
