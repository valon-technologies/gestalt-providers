package oidc

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	gestalt "github.com/valon-technologies/gestalt/sdk/go"
	"github.com/valon-technologies/gestalt/sdk/go/indexeddb"
)

const (
	grantStoreName              = "authentication_grants"
	grantOwnerStoreName         = "authentication_grant_owners"
	grantOwnershipModeStoreName = "authentication_grant_ownership_modes"
	tokenHashStoreName          = "authentication_token_hashes"
	pendingOAuthStoreName       = "authentication_pending_oauth"
	grantIndexBySubject         = "by_subject"
	grantIndexByOwnerSubject    = "by_owner_subject"
	tokenIndexByGrantID         = "by_grant_id"
	grantCategorySession        = "session"
	grantCategoryAPIToken       = "api_token"
	grantOwnershipLegacy        = "legacy_provider_subject"
	grantOwnershipCanonical     = "canonical_owner"
	grantOwnershipUnmanaged     = "unmanaged"
)

const defaultOAuthClientID = "gestaltd"

type grantStore struct {
	db      indexeddb.Database
	grants  indexeddb.ObjectStore
	owners  indexeddb.ObjectStore
	modes   indexeddb.ObjectStore
	tokens  indexeddb.ObjectStore
	pending indexeddb.ObjectStore
	now     func() time.Time
}

type issuedGrant struct {
	grantID     string
	accessToken string
	expiresIn   int64
}

func openGrantStore(ctx context.Context, db indexeddb.Database, now func() time.Time) (*grantStore, error) {
	if db == nil {
		return nil, fmt.Errorf("indexeddb database is required")
	}
	if now == nil {
		now = time.Now
	}
	return &grantStore{
		db:      db,
		grants:  db.ObjectStore(grantStoreName),
		owners:  db.ObjectStore(grantOwnerStoreName),
		modes:   db.ObjectStore(grantOwnershipModeStoreName),
		tokens:  db.ObjectStore(tokenHashStoreName),
		pending: db.ObjectStore(pendingOAuthStoreName),
		now:     now,
	}, nil
}

func grantStoreSchema() gestalt.ObjectStoreOptions {
	return gestalt.ObjectStoreOptions{
		Indexes: []gestalt.IndexSchema{
			{Name: grantIndexBySubject, KeyPath: []string{"subject"}},
		},
		Columns: []gestalt.ColumnDef{
			{Name: "id", Type: gestalt.TypeString, PrimaryKey: true},
			{Name: "subject", Type: gestalt.TypeString, NotNull: true},
			{Name: "scope", Type: gestalt.TypeString},
			{Name: "client_id", Type: gestalt.TypeString, NotNull: true},
			{Name: "created_at", Type: gestalt.TypeTime, NotNull: true},
			{Name: "expires_at", Type: gestalt.TypeTime, NotNull: true},
			{Name: "revoked", Type: gestalt.TypeBool, NotNull: true},
			{Name: "category", Type: gestalt.TypeString, NotNull: true},
			{Name: "name", Type: gestalt.TypeString},
		},
	}
}

func grantOwnerStoreSchema() gestalt.ObjectStoreOptions {
	return gestalt.ObjectStoreOptions{
		Indexes: []gestalt.IndexSchema{
			{Name: grantIndexByOwnerSubject, KeyPath: []string{"owner_subject"}},
		},
		Columns: []gestalt.ColumnDef{
			{Name: "id", Type: gestalt.TypeString, PrimaryKey: true},
			{Name: "owner_subject", Type: gestalt.TypeString, NotNull: true},
		},
	}
}

func grantOwnershipModeStoreSchema() gestalt.ObjectStoreOptions {
	return gestalt.ObjectStoreOptions{
		Columns: []gestalt.ColumnDef{
			{Name: "id", Type: gestalt.TypeString, PrimaryKey: true},
			{Name: "mode", Type: gestalt.TypeString, NotNull: true},
		},
	}
}

func tokenHashStoreSchema() gestalt.ObjectStoreOptions {
	return gestalt.ObjectStoreOptions{
		Indexes: []gestalt.IndexSchema{
			{Name: tokenIndexByGrantID, KeyPath: []string{"grant_id"}},
		},
		Columns: []gestalt.ColumnDef{
			{Name: "id", Type: gestalt.TypeString, PrimaryKey: true},
			{Name: "grant_id", Type: gestalt.TypeString, NotNull: true},
			{Name: "subject", Type: gestalt.TypeString, NotNull: true},
			{Name: "scope", Type: gestalt.TypeString},
			{Name: "client_id", Type: gestalt.TypeString, NotNull: true},
			{Name: "expires_at", Type: gestalt.TypeTime, NotNull: true},
		},
	}
}

func pendingOAuthStoreSchema() gestalt.ObjectStoreOptions {
	return gestalt.ObjectStoreOptions{
		Columns: []gestalt.ColumnDef{
			{Name: "id", Type: gestalt.TypeString, PrimaryKey: true},
			{Name: "redirect_uri", Type: gestalt.TypeString, NotNull: true},
			{Name: "client_id", Type: gestalt.TypeString},
			{Name: "scope", Type: gestalt.TypeString},
			{Name: "pkce_verifier", Type: gestalt.TypeString},
			{Name: "expires_at", Type: gestalt.TypeTime, NotNull: true},
		},
	}
}

func (s *grantStore) currentTime() time.Time {
	return s.now().UTC()
}

func (s *grantStore) storePendingOAuth(ctx context.Context, session pendingOAuthSession, ttl time.Duration) error {
	if session.state == "" {
		return fmt.Errorf("oidc auth: pending oauth state is required")
	}
	if ttl <= 0 {
		ttl = defaultPKCEVerifierTTL
	}
	if err := s.evictExpiredPendingOAuth(ctx); err != nil {
		return err
	}
	expiresAt := s.currentTime().Add(ttl)
	if err := s.pending.Put(ctx, gestalt.Record{
		"id":            session.state,
		"redirect_uri":  session.redirectURI,
		"client_id":     session.clientID,
		"scope":         session.scope,
		"pkce_verifier": session.pkceVerifier,
		"expires_at":    expiresAt,
	}); err != nil {
		return fmt.Errorf("oidc auth: persist pending authorization: %w", err)
	}
	return nil
}

func (s *grantStore) pendingOAuthForToken(ctx context.Context, req *gestalt.TokenRequest) (pendingOAuthSession, error) {
	state := strings.TrimSpace(req.State)
	if state == "" {
		return pendingOAuthSession{}, fmt.Errorf("oidc auth: state is required")
	}
	record, err := s.pending.Get(ctx, state)
	if err != nil {
		if errors.Is(err, gestalt.ErrNotFound) {
			return pendingOAuthSession{}, fmt.Errorf("oidc auth: pending authorization not found")
		}
		return pendingOAuthSession{}, fmt.Errorf("oidc auth: get pending authorization: %w", err)
	}
	if !recordTime(record, "expires_at").After(s.currentTime()) {
		_ = s.pending.Delete(ctx, state)
		return pendingOAuthSession{}, fmt.Errorf("oidc auth: pending authorization not found")
	}
	pending := pendingOAuthSession{
		state:        state,
		redirectURI:  recordString(record, "redirect_uri"),
		clientID:     recordString(record, "client_id"),
		scope:        recordString(record, "scope"),
		pkceVerifier: recordString(record, "pkce_verifier"),
		expiresAt:    recordTime(record, "expires_at"),
	}
	if pending.redirectURI != req.RedirectURI {
		return pendingOAuthSession{}, fmt.Errorf("oidc auth: pending authorization redirect_uri mismatch")
	}
	if clientID := strings.TrimSpace(req.ClientID); clientID != "" && pending.clientID != "" && pending.clientID != clientID {
		return pendingOAuthSession{}, fmt.Errorf("oidc auth: pending authorization client_id mismatch")
	}
	return pending, nil
}

func (s *grantStore) deletePendingOAuth(ctx context.Context, state string) {
	if strings.TrimSpace(state) == "" {
		return
	}
	if err := s.pending.Delete(ctx, state); err != nil && !errors.Is(err, gestalt.ErrNotFound) {
		return
	}
}

func (s *grantStore) evictExpiredPendingOAuth(ctx context.Context) error {
	records, err := s.pending.GetAll(ctx, nil)
	if err != nil && !errors.Is(err, gestalt.ErrNotFound) {
		return fmt.Errorf("oidc auth: list pending authorizations: %w", err)
	}
	now := s.currentTime()
	for _, record := range records {
		if !recordTime(record, "expires_at").After(now) {
			_ = s.pending.Delete(ctx, recordString(record, "id"))
		}
	}
	return nil
}

func (s *grantStore) issue(ctx context.Context, subject, scope, clientID, category string, ttl time.Duration) (*issuedGrant, error) {
	return s.issueNamedWithOwner(ctx, subject, "", scope, clientID, category, ttl, "")
}

func (s *grantStore) issueNamedWithOwner(ctx context.Context, subject, ownerSubject, scope, clientID, category string, ttl time.Duration, name string) (*issuedGrant, error) {
	if strings.TrimSpace(clientID) == "" {
		clientID = defaultOAuthClientID
	}
	if category == "" {
		category = grantCategorySession
	}
	now := s.currentTime()
	if ttl <= 0 {
		ttl = defaultSessionTTL
	}
	expiresAt := now.Add(ttl)
	grantID := "grant-" + uuid.NewString()
	accessToken := generateOpaqueToken()
	tokenHash := hashToken(accessToken)
	grantName := strings.TrimSpace(name)
	ownerSubject = strings.TrimSpace(ownerSubject)
	ownershipMode := grantOwnershipLegacy
	if ownerSubject != "" {
		ownershipMode = grantOwnershipCanonical
	} else if category == grantCategorySession {
		ownershipMode = grantOwnershipUnmanaged
	}
	transactionStores := []string{grantStoreName, tokenHashStoreName, grantOwnershipModeStoreName}
	if ownerSubject != "" {
		transactionStores = append(transactionStores, grantOwnerStoreName)
	}

	tx, err := s.db.Transaction(
		ctx,
		transactionStores,
		indexeddb.TransactionReadwrite,
		indexeddb.TransactionOptions{},
	)
	if err != nil {
		return nil, fmt.Errorf("oidc auth: begin grant transaction: %w", err)
	}
	grantStore := tx.ObjectStore(grantStoreName)
	tokenStore := tx.ObjectStore(tokenHashStoreName)
	if err := grantStore.Add(ctx, gestalt.Record{
		"id":         grantID,
		"subject":    subject,
		"scope":      scope,
		"client_id":  clientID,
		"created_at": now,
		"expires_at": expiresAt,
		"revoked":    false,
		"category":   category,
		"name":       grantName,
	}); err != nil {
		_ = tx.Abort(ctx)
		return nil, fmt.Errorf("oidc auth: persist grant: %w", err)
	}
	if err := tokenStore.Add(ctx, gestalt.Record{
		"id":         tokenHash,
		"grant_id":   grantID,
		"subject":    subject,
		"scope":      scope,
		"client_id":  clientID,
		"expires_at": expiresAt,
	}); err != nil {
		_ = tx.Abort(ctx)
		return nil, fmt.Errorf("oidc auth: persist token hash: %w", err)
	}
	modeStore := tx.ObjectStore(grantOwnershipModeStoreName)
	if err := modeStore.Add(ctx, gestalt.Record{
		"id":   grantID,
		"mode": ownershipMode,
	}); err != nil {
		_ = tx.Abort(ctx)
		return nil, fmt.Errorf("oidc auth: persist grant ownership mode: %w", err)
	}
	if ownerSubject != "" {
		ownerStore := tx.ObjectStore(grantOwnerStoreName)
		if err := ownerStore.Add(ctx, gestalt.Record{
			"id":            grantID,
			"owner_subject": ownerSubject,
		}); err != nil {
			_ = tx.Abort(ctx)
			return nil, fmt.Errorf("oidc auth: persist grant owner: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("oidc auth: commit grant transaction: %w", err)
	}
	return &issuedGrant{
		grantID:     grantID,
		accessToken: accessToken,
		expiresIn:   int64(ttl.Seconds()),
	}, nil
}

// introspect reports an inactive token only when the stores say so. A store
// error is returned instead: treating it as inactive would delete the token
// hash below and permanently invalidate a still-valid token.
func (s *grantStore) introspect(ctx context.Context, token string) (gestalt.IntrospectResponse, error) {
	inactive := gestalt.IntrospectResponse{Active: false}
	tokenHash := hashToken(token)
	record, err := s.tokens.Get(ctx, tokenHash)
	if errors.Is(err, gestalt.ErrNotFound) {
		return inactive, nil
	}
	if err != nil {
		return inactive, fmt.Errorf("oidc auth: get token hash: %w", err)
	}
	grantID := recordString(record, "grant_id")
	grantRecord, err := s.grants.Get(ctx, grantID)
	if err != nil && !errors.Is(err, gestalt.ErrNotFound) {
		return inactive, fmt.Errorf("oidc auth: get grant %q: %w", grantID, err)
	}
	now := s.currentTime()
	if err != nil ||
		recordBool(grantRecord, "revoked") ||
		!recordTime(grantRecord, "expires_at").After(now) ||
		!recordTime(record, "expires_at").After(now) {
		_ = s.tokens.Delete(ctx, tokenHash)
		return inactive, nil
	}
	return gestalt.IntrospectResponse{
		Active:   true,
		Subject:  recordString(record, "subject"),
		Scope:    recordString(record, "scope"),
		ClientID: recordString(record, "client_id"),
	}, nil
}

func (s *grantStore) listGrantIDs(ctx context.Context, subjects []string) ([]string, error) {
	now := s.currentTime()
	ids := make([]string, 0)
	seen := map[string]bool{}
	owned := map[string]bool{}
	for _, subject := range subjects {
		subject = strings.TrimSpace(subject)
		if subject == "" {
			continue
		}
		ownerRecords, err := s.owners.Index(grantIndexByOwnerSubject).GetAll(ctx, subject)
		if err != nil && !errors.Is(err, gestalt.ErrNotFound) {
			return nil, fmt.Errorf("oidc auth: list grant owners for subject %q: %w", subject, err)
		}
		for _, ownerRecord := range ownerRecords {
			grantID := recordString(ownerRecord, "id")
			if grantID == "" {
				continue
			}
			owned[grantID] = true
			record, err := s.grants.Get(ctx, grantID)
			if errors.Is(err, gestalt.ErrNotFound) {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("oidc auth: get owned grant %q: %w", grantID, err)
			}
			if !grantIsListable(record, now) {
				continue
			}
			ids = appendGrantID(ids, seen, record)
		}

		records, err := s.grants.Index(grantIndexBySubject).GetAll(ctx, subject)
		if errors.Is(err, gestalt.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("oidc auth: list grants for subject %q: %w", subject, err)
		}
		for _, record := range records {
			if owned[recordString(record, "id")] {
				continue
			}
			if !grantIsListable(record, now) {
				continue
			}
			owned, err := s.grantOwnedBy(ctx, record, subjects)
			if err != nil {
				return nil, err
			}
			if owned {
				ids = appendGrantID(ids, seen, record)
			}
		}
	}
	sort.Strings(ids)
	return ids, nil
}

func grantIsListable(record gestalt.Record, now time.Time) bool {
	return recordString(record, "category") == grantCategoryAPIToken &&
		!recordBool(record, "revoked") &&
		recordTime(record, "expires_at").After(now)
}

func appendGrantID(ids []string, seen map[string]bool, record gestalt.Record) []string {
	if id := recordString(record, "id"); id != "" && !seen[id] {
		seen[id] = true
		return append(ids, id)
	}
	return ids
}

func (s *grantStore) getGrant(ctx context.Context, grantID string, subjects []string) (*gestalt.GetGrantResponse, error) {
	record, err := s.grants.Get(ctx, grantID)
	if err != nil {
		if errors.Is(err, gestalt.ErrNotFound) {
			return nil, grantNotFound(grantID)
		}
		return nil, fmt.Errorf("oidc auth: get grant %q: %w", grantID, err)
	}
	owned, err := s.grantOwnedBy(ctx, record, subjects)
	if err != nil {
		return nil, err
	}
	if !owned || recordBool(record, "revoked") {
		return nil, grantNotFound(grantID)
	}
	if recordString(record, "category") != grantCategoryAPIToken {
		return nil, grantNotFound(grantID)
	}
	if !recordTime(record, "expires_at").After(s.currentTime()) {
		return nil, grantNotFound(grantID)
	}
	return grantResponseFromRecord(record), nil
}

func (s *grantStore) revokeGrant(ctx context.Context, grantID string, subjects []string) error {
	record, err := s.grants.Get(ctx, grantID)
	if err != nil {
		if errors.Is(err, gestalt.ErrNotFound) {
			return grantNotFound(grantID)
		}
		return fmt.Errorf("oidc auth: get grant %q: %w", grantID, err)
	}
	owned, err := s.grantOwnedBy(ctx, record, subjects)
	if err != nil {
		return err
	}
	if !owned {
		return grantNotFound(grantID)
	}
	if recordString(record, "category") != grantCategoryAPIToken {
		return grantNotFound(grantID)
	}
	record["revoked"] = true
	if err := s.grants.Put(ctx, record); err != nil {
		return fmt.Errorf("oidc auth: revoke grant %q: %w", grantID, err)
	}
	tokenRecords, err := s.tokens.Index(tokenIndexByGrantID).GetAll(ctx, grantID)
	if err != nil && !errors.Is(err, gestalt.ErrNotFound) {
		return fmt.Errorf("oidc auth: list token hashes for grant %q: %w", grantID, err)
	}
	for _, tokenRecord := range tokenRecords {
		if id := recordString(tokenRecord, "id"); id != "" {
			_ = s.tokens.Delete(ctx, id)
		}
	}
	return nil
}

func (s *grantStore) grantOwnedBy(ctx context.Context, grantRecord gestalt.Record, subjects []string) (bool, error) {
	grantID := recordString(grantRecord, "id")
	ownershipMode, hasMode, err := s.grantOwnershipMode(ctx, grantID)
	if err != nil {
		return false, err
	}
	ownerRecord, hasOwner, err := s.grantOwnerRecord(ctx, grantID)
	if err != nil {
		return false, err
	}
	if ownershipMode == grantOwnershipCanonical || (!hasMode && hasOwner) {
		// Once the owner projection exists, it is the sole management identity.
		// Provider-native subjects remain valid for legacy grants below, but they
		// must not bypass an explicit canonical owner.
		if !hasOwner {
			return false, fmt.Errorf("oidc auth: owner projection missing for canonical grant %q", grantID)
		}
		return subjectMatches(recordString(ownerRecord, "owner_subject"), subjects), nil
	}
	if ownershipMode == grantOwnershipUnmanaged || (!hasMode && recordString(grantRecord, "category") == grantCategorySession) {
		return false, nil
	}
	if ownershipMode != grantOwnershipLegacy && ownershipMode != "" {
		return false, fmt.Errorf("oidc auth: unknown grant ownership mode %q for grant %q", ownershipMode, grantID)
	}
	if hasOwner {
		return false, fmt.Errorf("oidc auth: owner projection missing for canonical grant %q", grantID)
	}
	// Grants created before the owner projection existed retain their
	// provider-native subject. Session grants are intentionally unmanaged; any
	// other ownerless grant is a legacy management grant.
	return subjectMatches(recordString(grantRecord, "subject"), subjects), nil
}

func (s *grantStore) grantOwnershipMode(ctx context.Context, grantID string) (string, bool, error) {
	modeRecord, err := s.modes.Get(ctx, grantID)
	if errors.Is(err, gestalt.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("oidc auth: get grant ownership mode %q: %w", grantID, err)
	}
	return strings.TrimSpace(recordString(modeRecord, "mode")), true, nil
}

func (s *grantStore) grantOwnerRecord(ctx context.Context, grantID string) (gestalt.Record, bool, error) {
	ownerRecord, err := s.owners.Get(ctx, grantID)
	if errors.Is(err, gestalt.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("oidc auth: get grant owner %q: %w", grantID, err)
	}
	return ownerRecord, true, nil
}

func subjectMatches(subject string, allowed []string) bool {
	subject = strings.TrimSpace(subject)
	for _, candidate := range allowed {
		if subject == strings.TrimSpace(candidate) {
			return true
		}
	}
	return false
}

func grantNotFound(grantID string) error {
	return gestalt.NotFound(fmt.Sprintf("grant %q not found", grantID))
}

func grantResponseFromRecord(record gestalt.Record) *gestalt.GetGrantResponse {
	resp := &gestalt.GetGrantResponse{
		CreatedAt: recordTime(record, "created_at").Unix(),
		ExpiresAt: recordTime(record, "expires_at").Unix(),
		Name:      strings.TrimSpace(recordString(record, "name")),
	}
	if scope := strings.TrimSpace(recordString(record, "scope")); scope != "" {
		for _, part := range strings.Fields(scope) {
			resp.Scopes = append(resp.Scopes, gestalt.GrantScope{Scope: part})
		}
	}
	return resp
}

func generateOpaqueToken() string {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "tok-" + uuid.NewString()
	}
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func subjectForVerifiedEmail(email string) string {
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" {
		return ""
	}
	return "user:" + email
}

func recordString(record gestalt.Record, key string) string {
	value, _ := record[key].(string)
	return value
}

func recordBool(record gestalt.Record, key string) bool {
	value, _ := record[key].(bool)
	return value
}

func recordTime(record gestalt.Record, key string) time.Time {
	value, ok := record[key]
	if !ok || value == nil {
		return time.Time{}
	}
	switch raw := value.(type) {
	case time.Time:
		return raw.UTC()
	case *time.Time:
		if raw == nil {
			return time.Time{}
		}
		return raw.UTC()
	default:
		return time.Time{}
	}
}
