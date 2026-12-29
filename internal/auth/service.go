// Package auth implements signup, login, opaque token sessions with refresh
// rotation, and request authentication.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"chatserver/internal/httpx"
)

var (
	ErrInvalidCredentials = httpx.NewError(http.StatusUnauthorized, "invalid_credentials", "invalid username or password")
	ErrInvalidToken       = httpx.NewError(http.StatusUnauthorized, "invalid_token", "token is invalid, expired or revoked")
	ErrTokenReuse         = httpx.NewError(http.StatusUnauthorized, "token_reuse", "refresh token reuse detected; session family revoked")
	ErrUsernameTaken      = httpx.NewError(http.StatusConflict, "username_taken", "username is already taken")
)

var usernameRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{3,32}$`)

type Config struct {
	AccessTTL  time.Duration
	RefreshTTL time.Duration
	Argon      ArgonParams
}

type Service struct {
	pool      *pgxpool.Pool
	cfg       Config
	now       func() time.Time
	dummyHash string
}

func NewService(pool *pgxpool.Pool, cfg Config) (*Service, error) {
	// Used to keep login timing similar for unknown usernames.
	dummy, err := HashPassword("dummy-password-for-timing", cfg.Argon)
	if err != nil {
		return nil, err
	}
	return &Service{pool: pool, cfg: cfg, now: time.Now, dummyHash: dummy}, nil
}

// SetClock overrides the clock (tests only).
func (s *Service) SetClock(now func() time.Time) { s.now = now }

type User struct {
	ID       uuid.UUID `json:"id"`
	Username string    `json:"username"`
}

type Tokens struct {
	User             User      `json:"user"`
	AccessToken      string    `json:"access_token"`
	RefreshToken     string    `json:"refresh_token"`
	AccessExpiresAt  time.Time `json:"access_expires_at"`
	RefreshExpiresAt time.Time `json:"refresh_expires_at"`
}

// Principal is the authenticated identity attached to a request or connection.
type Principal struct {
	UserID    uuid.UUID
	SessionID uuid.UUID
	ExpiresAt time.Time
}

func newToken() (string, []byte, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", nil, err
	}
	tok := base64.RawURLEncoding.EncodeToString(b)
	return tok, hashToken(tok), nil
}

// Tokens carry 256 bits of entropy, so a fast hash is sufficient for storage.
func hashToken(tok string) []byte {
	h := sha256.Sum256([]byte(tok))
	return h[:]
}

func validateCredentials(username, password string) error {
	if !usernameRE.MatchString(username) {
		return httpx.NewError(http.StatusBadRequest, "invalid_username", "username must be 3-32 characters of letters, digits, '_', '.', '-'")
	}
	if n := utf8.RuneCountInString(password); n < 8 || len(password) > 256 {
		return httpx.NewError(http.StatusBadRequest, "invalid_password", "password must be 8-256 bytes and at least 8 characters")
	}
	return nil
}

func (s *Service) Signup(ctx context.Context, username, password string) (*Tokens, error) {
	if err := validateCredentials(username, password); err != nil {
		return nil, err
	}
	hash, err := HashPassword(password, s.cfg.Argon)
	if err != nil {
		return nil, err
	}
	var out *Tokens
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var u User
		err := tx.QueryRow(ctx, `INSERT INTO users (username) VALUES ($1) RETURNING id, username`, username).Scan(&u.ID, &u.Username)
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return ErrUsernameTaken
			}
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO credentials (user_id, password_hash) VALUES ($1, $2)`, u.ID, hash); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO user_settings (user_id) VALUES ($1)`, u.ID); err != nil {
			return err
		}
		out, err = s.issue(ctx, tx, u, uuid.New())
		return err
	})
	return out, err
}

func (s *Service) Login(ctx context.Context, username, password string) (*Tokens, error) {
	var u User
	var hash string
	err := s.pool.QueryRow(ctx, `SELECT u.id, u.username, c.password_hash FROM users u
		JOIN credentials c ON c.user_id = u.id WHERE lower(u.username) = lower($1)`, username).Scan(&u.ID, &u.Username, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		_, _ = VerifyPassword(password, s.dummyHash)
		return nil, ErrInvalidCredentials
	}
	if err != nil {
		return nil, err
	}
	ok, err := VerifyPassword(password, hash)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrInvalidCredentials
	}
	var out *Tokens
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		out, err = s.issue(ctx, tx, u, uuid.New())
		return err
	})
	return out, err
}

func (s *Service) issue(ctx context.Context, tx pgx.Tx, u User, family uuid.UUID) (*Tokens, error) {
	access, accessHash, err := newToken()
	if err != nil {
		return nil, err
	}
	refresh, refreshHash, err := newToken()
	if err != nil {
		return nil, err
	}
	now := s.now()
	t := &Tokens{
		User:             u,
		AccessToken:      access,
		RefreshToken:     refresh,
		AccessExpiresAt:  now.Add(s.cfg.AccessTTL).UTC(),
		RefreshExpiresAt: now.Add(s.cfg.RefreshTTL).UTC(),
	}
	_, err = tx.Exec(ctx, `INSERT INTO sessions (user_id, family_id, access_hash, refresh_hash, access_expires_at, refresh_expires_at, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, u.ID, family, accessHash, refreshHash, t.AccessExpiresAt, t.RefreshExpiresAt, now)
	return t, err
}

// Refresh rotates a refresh token. Presenting an already-rotated token is
// treated as theft: the entire session family is revoked.
func (s *Service) Refresh(ctx context.Context, refreshToken string) (*Tokens, error) {
	if refreshToken == "" {
		return nil, ErrInvalidToken
	}
	var out *Tokens
	var reuse bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			sessID, family uuid.UUID
			u              User
			refreshExp     time.Time
			rotatedAt      *time.Time
			revokedAt      *time.Time
		)
		err := tx.QueryRow(ctx, `SELECT s.id, s.family_id, s.refresh_expires_at, s.rotated_at, s.revoked_at, u.id, u.username
			FROM sessions s JOIN users u ON u.id = s.user_id
			WHERE s.refresh_hash = $1 FOR UPDATE OF s`, hashToken(refreshToken)).
			Scan(&sessID, &family, &refreshExp, &rotatedAt, &revokedAt, &u.ID, &u.Username)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrInvalidToken
		}
		if err != nil {
			return err
		}
		now := s.now()
		if rotatedAt != nil {
			// Reuse: revoke the family and commit that revocation.
			reuse = true
			_, err := tx.Exec(ctx, `UPDATE sessions SET revoked_at = $2 WHERE family_id = $1 AND revoked_at IS NULL`, family, now)
			return err
		}
		if revokedAt != nil || !now.Before(refreshExp) {
			return ErrInvalidToken
		}
		if _, err := tx.Exec(ctx, `UPDATE sessions SET rotated_at = $2, revoked_at = $2 WHERE id = $1`, sessID, now); err != nil {
			return err
		}
		out, err = s.issue(ctx, tx, u, family)
		return err
	})
	if err != nil {
		return nil, err
	}
	if reuse {
		return nil, ErrTokenReuse
	}
	return out, nil
}

// Logout revokes every session in the caller's family.
func (s *Service) Logout(ctx context.Context, p Principal) error {
	_, err := s.pool.Exec(ctx, `UPDATE sessions SET revoked_at = $2
		WHERE family_id = (SELECT family_id FROM sessions WHERE id = $1) AND revoked_at IS NULL`, p.SessionID, s.now())
	return err
}

// Authenticate resolves an access token to a principal.
func (s *Service) Authenticate(ctx context.Context, accessToken string) (Principal, error) {
	if accessToken == "" {
		return Principal{}, ErrInvalidToken
	}
	var p Principal
	err := s.pool.QueryRow(ctx, `SELECT user_id, id, access_expires_at FROM sessions
		WHERE access_hash = $1 AND revoked_at IS NULL AND access_expires_at > $2`, hashToken(accessToken), s.now()).
		Scan(&p.UserID, &p.SessionID, &p.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Principal{}, ErrInvalidToken
	}
	return p, err
}

// SessionActive reports whether a session is still valid. Long-lived
// connections call it periodically so revocation and expiry take effect.
func (s *Service) SessionActive(ctx context.Context, sessionID uuid.UUID) (bool, error) {
	var ok bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sessions
		WHERE id = $1 AND revoked_at IS NULL AND access_expires_at > $2)`, sessionID, s.now()).Scan(&ok)
	return ok, err
}

// ActiveSessions returns which of the given sessions are still valid, in
// one round trip (used by the node-wide heartbeat).
func (s *Service) ActiveSessions(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]bool, error) {
	out := make(map[uuid.UUID]bool, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	strs := make([]string, len(ids))
	for i, id := range ids {
		strs[i] = id.String()
	}
	rows, err := s.pool.Query(ctx, `SELECT id FROM sessions
		WHERE id = ANY($1::uuid[]) AND revoked_at IS NULL AND access_expires_at > $2`, strs, s.now())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}

func (s *Service) LookupUser(ctx context.Context, username string) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx, `SELECT id, username FROM users WHERE lower(username) = lower($1)`, username).Scan(&u.ID, &u.Username)
	if errors.Is(err, pgx.ErrNoRows) {
		return u, httpx.ErrNotFound
	}
	return u, err
}

func (s *Service) GetUser(ctx context.Context, id uuid.UUID) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx, `SELECT id, username FROM users WHERE id = $1`, id).Scan(&u.ID, &u.Username)
	if errors.Is(err, pgx.ErrNoRows) {
		return u, httpx.ErrNotFound
	}
	return u, err
}

// BearerToken extracts a token from "Authorization: Bearer <t>".
func BearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}
