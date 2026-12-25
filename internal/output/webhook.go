package output

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"time"

	"github.com/MoloF/unifraud/internal/config"
)

// maxAnswer is how much of an answer is read, so that the connection serves
// further. What the answer says means nothing.
const maxAnswer = 64 << 10

// webhook sends every message as a request of its own.
type webhook struct {
	url     string
	secret  string
	timeout time.Duration
	now     func() time.Time

	client *http.Client
}

func newWebhook(described *config.Output, now func() time.Time) *webhook {
	// The connections are the webhook's own, and they go with it.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// HTTP/1.1 only. A request that runs out of time closes its connection then,
	// and the next one opens another. Over HTTP/2 it ends alone: a connection
	// that has died without a word stays, and every request after that goes into
	// it. There is one request at a time, so HTTP/2 would give nothing for that.
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	// The copy still offers HTTP/2 in the handshake, by what the original has
	// put here, and could not speak it with a receiver that agrees.
	transport.TLSClientConfig = nil
	return &webhook{
		url:     described.URL,
		secret:  described.Secret,
		timeout: described.Timeout,
		now:     now,
		client: &http.Client{
			Transport: transport,
			// A POST that is redirected may come as a GET without a body, and
			// its 200 would acknowledge a message nobody has got.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (w *webhook) send(ctx context.Context, messages []Message) (int, error) {
	for i := range messages {
		// The process stops: the request before this one was the last.
		if i > 0 && ctx.Err() != nil {
			return i, nil
		}
		if err := w.post(context.WithoutCancel(ctx), &messages[i]); err != nil {
			return i, err
		}
	}
	return len(messages), nil
}

// post sends a message. It returns nil when the receiver has answered 2xx.
func (w *webhook) post(ctx context.Context, m *Message) error {
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(m.Body))
	if err != nil {
		// The error cites the address.
		return errors.New("the address does not make a request")
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", m.ID)
	if w.secret != "" {
		request.Header.Set("X-Unifraud-Signature", signature(w.secret, w.now().Unix(), m.Body))
	}
	answer, err := w.client.Do(request)
	if err != nil {
		return errors.New(whyNoAnswer(err))
	}
	defer func() { _ = answer.Body.Close() }()
	// The status is the answer. When the rest does not come, the message is
	// delivered all the same.
	_, _ = io.Copy(io.Discard, io.LimitReader(answer.Body, maxAnswer))
	if answer.StatusCode/100 != 2 {
		return fmt.Errorf("the receiver answered %d", answer.StatusCode)
	}
	return nil
}

func (w *webhook) close() {
	w.client.CloseIdleConnections()
}

// signature proves to the receiver that the body comes from the one who has the
// secret, and when. at is in seconds of Unix.
func signature(secret string, at int64, body []byte) string {
	moment := strconv.FormatInt(at, 10)
	mac := hmac.New(sha256.New, []byte(secret))
	// Write of a hash never fails.
	_, _ = mac.Write([]byte(moment + "."))
	_, _ = mac.Write(body)
	return "t=" + moment + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

// whyNoAnswer tells why a request has got no answer. The errors of the client
// cite the address of the webhook, its host or a piece of the answer, and the
// address may hold a token, so none of their text is taken.
func whyNoAnswer(err error) string {
	var timeout net.Error
	var lookup *net.DNSError
	var certificate *tls.CertificateVerificationError
	var plain tls.RecordHeaderError
	var system syscall.Errno
	switch {
	case errors.As(err, &timeout) && timeout.Timeout():
		return "no answer within the timeout"
	case errors.As(err, &lookup):
		return "the host is not found"
	case errors.As(err, &certificate):
		// The type tells an unknown authority from a wrong host and from a
		// certificate that has expired.
		return fmt.Sprintf("the certificate of the receiver is not accepted: %T", certificate.Err)
	case errors.As(err, &plain), errors.Is(err, http.ErrSchemeMismatch):
		return "the receiver does not speak TLS"
	case errors.As(err, &system):
		return system.Error()
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "the connection is closed before the answer"
	}
	return "the exchange with the receiver is broken"
}
