package testutil

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func Equal[T any](t *testing.T, expected, actual T, opts ...cmp.Option) {
	t.Helper()
	if diff := cmp.Diff(expected, actual, opts...); diff != "" {
		t.Errorf("\n%s", diff)
	}
}

func AssertRespBody[V any](t *testing.T, wantBody V, w *httptest.ResponseRecorder, opts ...cmp.Option) {
	t.Helper()

	actualBody := GetRespBody[V](t, w)
	str := cmp.Diff(wantBody, actualBody, opts...)
	if str != "" {
		t.Error(str)
	}
}

func GetRespBody[V any](t *testing.T, w *httptest.ResponseRecorder) V {
	t.Helper()

	resp := w.Result()
	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Error(err.Error())
	}

	var actualBody V
	if err = json.Unmarshal(b, &actualBody); err != nil {
		t.Errorf("failed to unmarshal response body: %s: %s", string(b), err.Error())
	}
	return actualBody
}
