// Package fake is a provider for tests: a driver named "fake" that speaks the protocol of openai, and
// a server with scripted answers, failures, waits and streams.
package fake

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/openai"
)

// Driver is the driver openai under the name "fake".
type Driver struct{ *openai.Driver }

// NewDriver makes the driver.
func NewDriver() Driver { return Driver{openai.New()} }

// Name is "fake".
func (Driver) Name() string { return "fake" }

// Describe is that of openai, under this driver's name.
func (d Driver) Describe() driver.Description {
	out := d.Driver.Describe()
	out.Name = d.Name()
	return out
}

// Answer is one scripted answer. The zero value is an empty 200.
type Answer struct {
	Status int             // 0 is 200
	Body   string          // a plain answer
	Events []string        // a stream: the data of each event
	Cut    bool            // the connection breaks after what is written
	Wait   <-chan struct{} // nothing is sent before this closes
	Stall  bool            // after what is written, stay open until the caller leaves
	Last   <-chan struct{} // the last event of a stream is not sent before this closes
}

// Asked is a request the server received.
type Asked struct {
	Method, Path string
	Header       http.Header
	Body         []byte
}

// Server is the provider's side.
type Server struct {
	*httptest.Server
	mu    sync.Mutex
	next  []Answer
	asked []Asked
	rest  func(Asked) Answer
}

// Otherwise gives the answers that the script does not hold.
func (s *Server) Otherwise(answer func(Asked) Answer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rest = answer
}

// NewServer starts a server; the test closes it. Without a script it answers a small chat completion.
func NewServer() *Server {
	s := &Server{}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// NewServerOn starts a server on this listener, for a program that dials no loopback address.
func NewServerOn(l net.Listener) *Server {
	s := &Server{}
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(s.serve))
	_ = s.Listener.Close()
	s.Listener = l
	s.Start()
	return s
}

// Script adds the next answers, in order.
func (s *Server) Script(a ...Answer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next = append(s.next, a...)
}

// Asked returns the requests received so far.
func (s *Server) Asked() []Asked {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Asked(nil), s.asked...)
}

// Target is a target that reaches this server.
func (s *Server) Target(model string) driver.Target {
	return driver.Target{BaseURL: s.URL, Secret: "fake-key", UpstreamModel: model}
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	s.asked = append(s.asked, Asked{r.Method, r.URL.Path, r.Header.Clone(), body})
	a := Answer{Body: defaultBody}
	if len(s.next) > 0 {
		a, s.next = s.next[0], s.next[1:]
	} else if s.rest != nil {
		a = s.rest(s.asked[len(s.asked)-1])
	}
	s.mu.Unlock()

	if a.Wait != nil {
		select {
		case <-a.Wait:
		case <-r.Context().Done():
			return
		}
	}
	if a.Status == 0 {
		a.Status = http.StatusOK
	}
	flush := http.NewResponseController(w)
	if a.Events != nil {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(a.Status)
		for i, data := range a.Events {
			if a.Last != nil && i == len(a.Events)-1 {
				select {
				case <-a.Last:
				case <-r.Context().Done():
					return
				}
			}
			var named struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal([]byte(data), &named) // "[DONE]" has no name
			_, _ = w.Write(driver.FormatEvent(named.Type, []byte(data)))
			_ = flush.Flush()
		}
	} else {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(a.Status)
		_, _ = io.WriteString(w, a.Body)
	}
	_ = flush.Flush()
	if a.Stall {
		<-r.Context().Done()
	}
	if a.Cut {
		panic(http.ErrAbortHandler)
	}
}

const defaultBody = `{"id":"chatcmpl-1","object":"chat.completion","model":"fake",` +
	`"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],` +
	`"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`
