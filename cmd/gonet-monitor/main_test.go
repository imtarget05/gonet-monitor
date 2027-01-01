package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthHandlerReportsLiveProcess(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()

	healthHandler(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%q", response.Code, response.Body.String())
	}
	if response.Body.String() != "{\"status\":\"ok\"}\n" {
		t.Fatalf("unexpected body=%q", response.Body.String())
	}
}
