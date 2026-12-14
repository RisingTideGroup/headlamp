/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package kubeconfig

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newBodyRequest(t *testing.T, body string, contentLength int64) *http.Request {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, "http://example.invalid/api", io.NopCloser(strings.NewReader(body)))
	require.NoError(t, err)

	req.ContentLength = contentLength

	return req
}

// A body is buffered (and replayable) while the shared budget has room for it,
// and the reservation is returned to the caller to release.
func TestMakeBodyReplayableReservesFromBudget(t *testing.T) {
	budget := newByteBudget(100)
	req := newBodyRequest(t, "hello", 5)

	reserved := makeBodyReplayable(req, budget)

	assert.Equal(t, int64(5), reserved)
	assert.Equal(t, int64(95), budget.free.Load())
	require.NotNil(t, req.GetBody)

	again, err := req.GetBody()
	require.NoError(t, err)

	b, err := io.ReadAll(again)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(b))

	budget.release(reserved)
	assert.Equal(t, int64(100), budget.free.Load())
}

// With the budget spent, the body is streamed unchanged and nothing is reserved.
func TestMakeBodyReplayableStreamsWhenBudgetSpent(t *testing.T) {
	budget := newByteBudget(4)
	req := newBodyRequest(t, "hello", 5)

	reserved := makeBodyReplayable(req, budget)

	assert.Equal(t, int64(0), reserved)
	assert.Equal(t, int64(4), budget.free.Load())
	assert.Nil(t, req.GetBody)

	b, err := io.ReadAll(req.Body)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(b))
}

// A body of unknown length reserves the per-request maximum.
func TestMakeBodyReplayableUnknownLengthReservesMaximum(t *testing.T) {
	budget := newByteBudget(maxReplayableBodyBytes)
	req := newBodyRequest(t, "hello", -1)

	reserved := makeBodyReplayable(req, budget)

	assert.Equal(t, int64(maxReplayableBodyBytes), reserved)
	assert.Equal(t, int64(0), budget.free.Load())
	assert.NotNil(t, req.GetBody)
}

type recordingRoundTripper struct{ got *http.Request }

func (r *recordingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	r.got = req

	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// Idempotency keys are dropped so Go's HTTP/1 transport never resends a write
// the API server may already have acted on, and the budget is released after.
func TestReplayableBodyRoundTripperDropsIdempotencyKeysAndReleases(t *testing.T) {
	before := replayBudget.free.Load()
	base := &recordingRoundTripper{}
	req := newBodyRequest(t, "hello", 5)
	req.Header.Set("Idempotency-Key", "a")
	req.Header.Set("X-Idempotency-Key", "b")

	resp, err := replayableBodyRoundTripper{base: base}.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Empty(t, base.got.Header.Get("Idempotency-Key"))
	assert.Empty(t, base.got.Header.Get("X-Idempotency-Key"))
	assert.Equal(t, "a", req.Header.Get("Idempotency-Key"), "the caller's request is not modified")
	assert.NotNil(t, base.got.GetBody)
	assert.Equal(t, before, replayBudget.free.Load())
}
