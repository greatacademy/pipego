package google

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	googleCloudScope       = "https://www.googleapis.com/auth/cloud-platform"
	defaultGoogleTokenURI  = "https://oauth2.googleapis.com/token"
	tokenRefreshMarginSecs = 60
)

// CloudCredentials configures authentication for Google Cloud Speech-to-Text and
// Text-to-Speech services using a Service Account JSON key, a pre-minted
// AccessToken, or a custom TokenSource callback.
type CloudCredentials struct {
	// CredentialsJSON holds raw Service Account JSON key bytes.
	CredentialsJSON []byte
	// CredentialsFile holds the path to a Service Account JSON file.
	// Falls back to GOOGLE_APPLICATION_CREDENTIALS when CredentialsJSON,
	// AccessToken, and TokenSource are all unset.
	CredentialsFile string
	// AccessToken provides a static Bearer token (useful for tests or external auth).
	AccessToken string
	// TokenSource overrides token retrieval when non-nil.
	TokenSource func(ctx context.Context) (string, error)
	// TokenHTTPClient optionally overrides the HTTP client used for OAuth2 token exchange.
	TokenHTTPClient *http.Client
}

type serviceAccountKey struct {
	Type        string `json:"type"`
	ProjectID   string `json:"project_id"`
	PrivateKey  string `json:"private_key"`
	ClientEmail string `json:"client_email"`
	TokenURI    string `json:"token_uri"`
}

type cloudTokenProvider struct {
	creds      CloudCredentials
	httpClient *http.Client

	mu        sync.Mutex
	sa        *serviceAccountKey
	rsaKey    *rsa.PrivateKey
	token     string
	expiresAt time.Time
}

func newCloudTokenProvider(creds CloudCredentials) (*cloudTokenProvider, error) {
	hc := creds.TokenHTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 15 * time.Second}
	}
	tp := &cloudTokenProvider{
		creds:      creds,
		httpClient: hc,
	}

	raw := creds.CredentialsJSON
	if len(raw) == 0 && creds.TokenSource == nil && creds.AccessToken == "" {
		path := creds.CredentialsFile
		if path == "" {
			path = os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
		}
		if path != "" {
			b, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read google credentials file %q: %w", path, err)
			}
			raw = b
		}
	}

	if len(raw) > 0 {
		var sa serviceAccountKey
		if err := json.Unmarshal(raw, &sa); err != nil {
			return nil, fmt.Errorf("parse google service account json: %w", err)
		}
		if sa.ClientEmail == "" || sa.PrivateKey == "" {
			return nil, errors.New("google service account json missing client_email or private_key")
		}
		key, err := parseRSAPrivateKeyPEM(sa.PrivateKey)
		if err != nil {
			return nil, fmt.Errorf("parse google service account private_key: %w", err)
		}
		if sa.TokenURI == "" {
			sa.TokenURI = defaultGoogleTokenURI
		}
		tp.sa = &sa
		tp.rsaKey = key
	}

	return tp, nil
}

func (p *cloudTokenProvider) ProjectID() string {
	if p != nil && p.sa != nil {
		return p.sa.ProjectID
	}
	return ""
}

func (p *cloudTokenProvider) Token(ctx context.Context) (string, error) {
	if p.creds.TokenSource != nil {
		return p.creds.TokenSource(ctx)
	}
	if p.creds.AccessToken != "" {
		return p.creds.AccessToken, nil
	}

	p.mu.Lock()
	if p.token != "" && time.Now().Add(tokenRefreshMarginSecs*time.Second).Before(p.expiresAt) {
		tok := p.token
		p.mu.Unlock()
		return tok, nil
	}
	sa := p.sa
	rsaKey := p.rsaKey
	p.mu.Unlock()

	if sa == nil || rsaKey == nil {
		return "", errors.New("no google cloud credentials configured (set CredentialsJSON, CredentialsFile, GOOGLE_APPLICATION_CREDENTIALS, AccessToken, or TokenSource)")
	}

	assertion, err := signServiceAccountJWT(sa, rsaKey, googleCloudScope, time.Now())
	if err != nil {
		return "", err
	}

	form := url.Values{}
	form.Set("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
	form.Set("assertion", assertion)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sa.TokenURI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("google oauth2 token exchange: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("google oauth2 token status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var tr struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
		return "", fmt.Errorf("decode google oauth2 token response: %w", err)
	}
	if tr.AccessToken == "" {
		return "", errors.New("google oauth2 token response missing access_token")
	}
	if tr.ExpiresIn <= 0 {
		tr.ExpiresIn = 3600
	}

	p.mu.Lock()
	p.token = tr.AccessToken
	p.expiresAt = time.Now().Add(time.Duration(tr.ExpiresIn) * time.Second)
	p.mu.Unlock()

	return tr.AccessToken, nil
}

func parseRSAPrivateKeyPEM(pemStr string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemStr))
	if block == nil {
		return nil, errors.New("invalid PEM block")
	}
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := k.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("PKCS8 key is not RSA")
		}
		return rsaKey, nil
	}
	return x509.ParsePKCS1PrivateKey(block.Bytes)
}

func signServiceAccountJWT(sa *serviceAccountKey, key *rsa.PrivateKey, scope string, now time.Time) (string, error) {
	hdrJSON, err := json.Marshal(map[string]string{
		"alg": "RS256",
		"typ": "JWT",
	})
	if err != nil {
		return "", err
	}
	claimsJSON, err := json.Marshal(map[string]any{
		"iss":   sa.ClientEmail,
		"scope": scope,
		"aud":   sa.TokenURI,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	})
	if err != nil {
		return "", err
	}

	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(hdrJSON) + "." + enc.EncodeToString(claimsJSON)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		return "", fmt.Errorf("sign jwt: %w", err)
	}
	return signingInput + "." + enc.EncodeToString(sig), nil
}
