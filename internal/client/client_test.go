package client

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// Deleting something already gone must succeed, like table Delete, so a
// destroy after an out-of-band delete doesn't fail.
func TestDeleteIgnoresNotFound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"code":404}`, http.StatusNotFound)
	}))
	defer srv.Close()
	c, _ := NewPinotClient(srv.URL, "", "")
	ctx := t.Context()

	if err := c.DeleteUserWithComponent(ctx, "u", "BROKER"); err != nil {
		t.Errorf("DeleteUserWithComponent: %v", err)
	}
	if err := c.DeleteSchema(ctx, "s"); err != nil {
		t.Errorf("DeleteSchema: %v", err)
	}
	if err := c.DeleteTableByLogical(ctx, "t", "OFFLINE"); err != nil {
		t.Errorf("DeleteTableByLogical: %v", err)
	}
}

// Pinot answers 200 {"<user>_<COMPONENT>": null} for a missing user.
func TestGetUserNullEntryIsNotFound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"u_BROKER": null}`))
	}))
	defer srv.Close()
	c, _ := NewPinotClient(srv.URL, "", "")

	if _, err := c.GetUser(t.Context(), "u", "broker"); !IsNotFound(err) {
		t.Fatalf("want a 404 APIError, got %v", err)
	}
}
