package model

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MoloF/unifraud/internal/config"
)

// maxAnswer is the most an external model may answer: a good answer is one
// number and a few names.
const maxAnswer = 64 << 10

// service is where an external model is, the weights of its bundle.
type service struct {
	URL  string `json:"url"`
	Name string `json:"name"`
}

func (s *service) check() error {
	if problem := config.URLProblem(s.URL); problem != "" {
		return errors.New("model.url: " + problem)
	}
	if s.Name == "" {
		return errors.New("model.name: is required")
	}
	return nil
}

// inferURL is the address of the calls. The name is one part of the path,
// whatever signs it has.
func (s *service) inferURL() (string, error) {
	address, err := url.Parse(s.URL)
	if err != nil {
		// The error cites the address.
		return "", errors.New("model.url: is not a URL")
	}
	path, escaped := strings.TrimSuffix(address.Path, "/"), strings.TrimSuffix(address.EscapedPath(), "/")
	address.Path = path + "/v2/models/" + s.Name + "/infer"
	address.RawPath = escaped + "/v2/models/" + url.PathEscape(s.Name) + "/infer"
	return address.String(), nil
}

// remote scores by a service that speaks the Open Inference Protocol V2. No
// error of it holds the address: there may be a password in it.
type remote struct {
	url         string
	features    int
	calibration calibration
	timeout     time.Duration
	client      *http.Client
}

// newRemote returns the scorer of a checked service. workers is how many
// goroutines call it at once.
func newRemote(at *service, features int, calibration calibration, timeout time.Duration, workers int) (*remote, error) {
	address, err := at.inferURL()
	if err != nil {
		return nil, err
	}
	// The connections are the model's own, and they go with it.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// HTTP/1.1 only. A call that runs out of time closes its connection then, and
	// the next one opens another. Over HTTP/2 a connection that has died without a
	// word would stay, and every call after that would go into it.
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	// The copy still offers HTTP/2 in the handshake, by what the original has put
	// here.
	transport.TLSClientConfig = nil
	// Every worker keeps a connection. The default of two would open a new one for
	// almost every event.
	transport.MaxIdleConns, transport.MaxIdleConnsPerHost = workers, workers
	return &remote{
		url:         address,
		features:    features,
		calibration: calibration,
		timeout:     timeout,
		client: &http.Client{
			Transport: transport,
			// A vector goes where the bundle says and nowhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// withTimeout returns the same model with another budget of a call. The two
// share the connections.
func (r *remote) withTimeout(timeout time.Duration) *remote {
	other := *r
	other.timeout = timeout
	return &other
}

// tensor is the input of a call: one row of features.
type tensor struct {
	Name     string    `json:"name"`
	Shape    [2]int    `json:"shape"`
	Datatype string    `json:"datatype"`
	Data     []float64 `json:"data"`
}

type inferRequest struct {
	Inputs [1]tensor `json:"inputs"`
}

// inferAnswer has the outputs as they came: only the first one is read, the
// others may be of any type.
type inferAnswer struct {
	Outputs []json.RawMessage `json:"outputs"`
}

type inferOutput struct {
	Datatype string `json:"datatype"`
	// Data is read by pointers so that null is not a zero.
	Data []*float64 `json:"data"`
}

func (r *remote) Score(ctx context.Context, x []float64) (Result, error) {
	if len(x) != r.features {
		return Result{}, errLength
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	raw, err := r.infer(ctx, x)
	if err != nil {
		return Result{}, err
	}
	return r.calibration.result(raw)
}

// infer makes one call. There is no second attempt: the next event calls again.
func (r *remote) infer(ctx context.Context, x []float64) (float64, error) {
	if x == nil {
		// null is not a list without values.
		x = []float64{}
	}
	body, err := json.Marshal(inferRequest{Inputs: [1]tensor{{Name: "features", Shape: [2]int{1, len(x)}, Datatype: "FP64", Data: x}}})
	if err != nil {
		return 0, errors.New("the vector has a value that is not a finite number")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if err != nil {
		return 0, errors.New("the address does not make a request")
	}
	request.Header.Set("Content-Type", "application/json")
	answer, err := r.client.Do(request)
	if isTimeout(err) {
		return 0, errTimeout
	}
	if err != nil {
		// The error cites the address.
		return 0, errors.New("the service is not reached")
	}
	defer func() { _ = answer.Body.Close() }()
	// One byte more than allowed tells an answer that is too long. An answer read
	// to its end leaves the connection to the next call.
	text, err := io.ReadAll(io.LimitReader(answer.Body, maxAnswer+1))
	switch {
	case answer.StatusCode != http.StatusOK:
		return 0, fmt.Errorf("the service answered %d", answer.StatusCode)
	case isTimeout(err):
		return 0, errTimeout
	case err != nil:
		return 0, errors.New("the answer broke off")
	case len(text) > maxAnswer:
		return 0, fmt.Errorf("the answer is longer than %d bytes", maxAnswer)
	}
	return scoreOf(text)
}

func isTimeout(err error) bool {
	var timeout net.Error
	return errors.As(err, &timeout) && timeout.Timeout()
}

// scoreOf takes the only number of the first output. The errors do not cite the
// answer.
func scoreOf(text []byte) (float64, error) {
	var answer inferAnswer
	if err := json.Unmarshal(text, &answer); err != nil {
		return 0, fmt.Errorf("the answer is not one of the protocol: %w", withoutValue(err))
	}
	if len(answer.Outputs) == 0 {
		return 0, errors.New("the answer has no outputs")
	}
	var first inferOutput
	if err := json.Unmarshal(answer.Outputs[0], &first); err != nil {
		return 0, fmt.Errorf("the first output is not one of the protocol: %w", withoutValue(err))
	}
	if first.Datatype != "FP64" && first.Datatype != "FP32" {
		return 0, errors.New("the datatype of the first output is neither FP64 nor FP32")
	}
	if len(first.Data) != 1 || first.Data[0] == nil {
		return 0, fmt.Errorf("the first output has not one number: %d values", len(first.Data))
	}
	return *first.Data[0], nil
}
