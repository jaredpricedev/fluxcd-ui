package oidc

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Session cookies are sealed by an AEAD that draws its own nonce (FIPS
// 140-3). A cookie sealed before, with a nonce the code drew, has the same
// layout and must still open: nobody is signed out by an upgrade.
func TestSessionCookiesSealedBeforeStillOpen(t *testing.T) {
	block, err := aes.NewCipher(deriveKey("a session secret of at least 32 bytes"))
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	p := &Provider{aead: aead}

	before, err := cipher.NewGCM(block)
	if err != nil {
		t.Skipf("GCM with caller nonces is refused here (%v)", err)
	}
	nonce := make([]byte, before.NonceSize())
	_, _ = rand.Read(nonce)
	old := before.Seal(nonce, nonce, []byte(`{"user":"ada"}`), nil)

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.AddCookie(&http.Cookie{Name: "old", Value: base64.RawURLEncoding.EncodeToString(old)})
	var got map[string]string
	if err := p.readCookie(r, "old", &got); err != nil || got["user"] != "ada" {
		t.Fatalf("old cookie: %v, %v", got, err)
	}

	rec := httptest.NewRecorder()
	p.writeCookie(rec, r, "new", map[string]string{"user": "bob"}, time.Minute)
	r = httptest.NewRequest(http.MethodGet, "/", nil)
	for _, c := range rec.Result().Cookies() {
		r.AddCookie(c)
	}
	got = nil
	if err := p.readCookie(r, "new", &got); err != nil || got["user"] != "bob" {
		t.Fatalf("new cookie: %v, %v", got, err)
	}
	r.Header.Set("Cookie", "new=AAAA")
	if err := p.readCookie(r, "new", &got); err == nil {
		t.Fatal("a short cookie opened")
	}
}
