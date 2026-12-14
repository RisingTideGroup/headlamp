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
	"bytes"
	"io"
	"net/http"
	"sync/atomic"
)

// maxReplayableBodyBytes is the largest request body the cluster proxy keeps in
// memory so it can be sent again. It matches the API server's default
// --max-request-bytes (3 MiB); larger bodies are streamed as before.
const maxReplayableBodyBytes = 3 << 20

// maxBufferedBodyBytes caps the memory all in-flight requests together may use
// for replayable bodies. Bodies are buffered before the API server has seen the
// request, so before it has checked the caller's token: without a shared cap,
// many concurrent (or slowly sent) bodies would each hold up to
// maxReplayableBodyBytes. Once the budget is spent, further bodies are streamed
// unchanged (not replayable), as they were before.
const maxBufferedBodyBytes = 64 << 20

// replayBudget is the shared byte budget for buffered request bodies.
var replayBudget = newByteBudget(maxBufferedBodyBytes)

// byteBudget is a counter of bytes that may still be reserved.
type byteBudget struct {
	free atomic.Int64
}

func newByteBudget(n int64) *byteBudget {
	b := &byteBudget{}
	b.free.Store(n)

	return b
}

// reserve takes n bytes from the budget, or nothing and false if fewer are free.
func (b *byteBudget) reserve(n int64) bool {
	for {
		free := b.free.Load()
		if free < n {
			return false
		}

		if b.free.CompareAndSwap(free, free-n) {
			return true
		}
	}
}

func (b *byteBudget) release(n int64) {
	b.free.Add(n)
}

// replayableBodyRoundTripper makes each request's body replayable (see
// makeBodyReplayable) before handing it to the base transport. It works on a
// copy, as RoundTrippers must not modify the request they are given.
type replayableBodyRoundTripper struct {
	base http.RoundTripper
}

func (rt replayableBodyRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil || req.Body == http.NoBody || req.GetBody != nil {
		return rt.base.RoundTrip(req)
	}

	out := req.Clone(req.Context())

	// Go's HTTP/1 transport also retries a request with GetBody on a reused
	// connection when it carries an idempotency key, even if the server may
	// already have acted on it. The API server ignores these headers, so drop
	// them: only the HTTP/2 GOAWAY retry, which is safe, should replay a write.
	out.Header.Del("Idempotency-Key")
	out.Header.Del("X-Idempotency-Key")

	reserved := makeBodyReplayable(out, replayBudget)
	defer replayBudget.release(reserved)

	return rt.base.RoundTrip(out)
}

// makeBodyReplayable lets the HTTP transport resend a request's body.
//
// An HTTP/2 server may close a connection with a graceful GOAWAY while a
// request is in flight, which API servers and the load balancers in front of
// them do routinely. The transport then retries the request on a new
// connection, but only if it can rewind the body: without Request.GetBody a
// POST, PUT or PATCH fails ("cannot retry ... after Request.Body was written;
// define Request.GetBody") and the proxy answers 502. Bodyless requests are
// unaffected.
//
// The body is buffered only if its size can be reserved from budget; it returns
// the bytes it reserved, which the caller releases once the request is done.
func makeBodyReplayable(req *http.Request, budget *byteBudget) int64 {
	if req.Body == nil || req.Body == http.NoBody || req.GetBody != nil {
		return 0
	}

	if req.ContentLength > maxReplayableBodyBytes {
		return 0
	}

	// Reserve the declared length, or the most a body may be when it is unknown.
	reserved := int64(maxReplayableBodyBytes)
	if req.ContentLength > 0 {
		reserved = req.ContentLength
	}

	if !budget.reserve(reserved) {
		return 0
	}

	original := req.Body

	buf, err := io.ReadAll(io.LimitReader(original, maxReplayableBodyBytes+1))
	if err != nil || len(buf) > maxReplayableBodyBytes {
		// Too large (unknown length) or unreadable: hand the transport what was
		// read followed by the rest of the stream, which it sends unchanged and
		// cannot retry, as before.
		req.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(buf), original), original}

		return reserved
	}

	_ = original.Close()

	req.Body = io.NopCloser(bytes.NewReader(buf))
	req.ContentLength = int64(len(buf))
	req.TransferEncoding = nil
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(buf)), nil
	}

	return reserved
}
