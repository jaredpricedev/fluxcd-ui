package notify

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Sink delivers events to one destination. Send is called from the
// Notifier's worker; it is retried when it fails with an error other than a
// permanent one. Errors must not contain the sink's URL (it is a secret).
type Sink interface {
	// Name identifies the sink in logs, e.g. "slack".
	Name() string
	Send(ctx context.Context, ev Event) error
}

// Options configures a Notifier.
type Options struct {
	Sinks []Sink
	// Events lists the event types to send; empty sends all of them.
	Events []string
	// PublicURL is the external base URL of the UI, which relative
	// Event.Links are resolved against.
	PublicURL string
	// QueueSize is the number of events waiting for delivery beyond which
	// new events are dropped (default 256).
	QueueSize int
	// Attempts per sink and event (default 3), Backoff before the second
	// attempt (default 1s, doubling), and Timeout of each attempt (default
	// 10s).
	Attempts int
	Backoff  time.Duration
	Timeout  time.Duration
	Log      *slog.Logger
}

// Notifier sends events to its sinks in the background. A nil *Notifier is
// valid and sends nothing.
type Notifier struct {
	sinks     []Sink
	allowed   map[string]bool
	publicURL string
	attempts  int
	backoff   time.Duration
	timeout   time.Duration
	log       *slog.Logger

	mu     sync.RWMutex
	closed bool
	queue  chan Event
	done   chan struct{}
	ctx    context.Context // canceled when Close gives up draining
	cancel context.CancelFunc
}

// New starts a Notifier. It returns nil, a valid Notifier that does nothing,
// when no sink is given, and an error for unknown event types.
func New(opts Options) (*Notifier, error) {
	allowed, err := ParseTypes(opts.Events)
	if err != nil {
		return nil, err
	}
	if opts.PublicURL != "" {
		u, err := url.Parse(opts.PublicURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("invalid public URL %q: want http(s)://host[/path]", opts.PublicURL)
		}
	}
	if len(opts.Sinks) == 0 {
		return nil, nil
	}
	n := &Notifier{
		sinks:     opts.Sinks,
		allowed:   allowed,
		publicURL: strings.TrimRight(opts.PublicURL, "/"),
		attempts:  opts.Attempts,
		backoff:   opts.Backoff,
		timeout:   opts.Timeout,
		log:       opts.Log,
		queue:     make(chan Event, cmp.Or(max(opts.QueueSize, 0), 256)),
		done:      make(chan struct{}),
	}
	if n.attempts <= 0 {
		n.attempts = 3
	}
	if n.backoff <= 0 {
		n.backoff = time.Second
	}
	if n.timeout <= 0 {
		n.timeout = 10 * time.Second
	}
	if n.log == nil {
		n.log = slog.Default()
	}
	n.log = n.log.With("component", "notify")
	n.ctx, n.cancel = context.WithCancel(context.Background())
	go n.run()
	return n, nil
}

// Wants reports whether events of type t are sent.
func (n *Notifier) Wants(t string) bool {
	return n != nil && n.allowed[t]
}

// Sinks names the configured sinks.
func (n *Notifier) Sinks() []string {
	if n == nil {
		return nil
	}
	out := make([]string, len(n.sinks))
	for i, s := range n.sinks {
		out[i] = s.Name()
	}
	return out
}

// Notify queues ev for delivery and returns at once. Events of types that
// are not wanted are ignored, and events are dropped (and logged) when the
// queue is full.
func (n *Notifier) Notify(ev Event) {
	if n == nil || !n.allowed[ev.Type] {
		return
	}
	if ev.Severity == "" {
		ev.Severity = DefaultSeverity(ev.Type)
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now()
	}
	ev.Link = n.absolute(ev.Link)

	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.closed {
		return
	}
	select {
	case n.queue <- ev:
	default:
		n.log.Warn("notification queue full, dropping event", "type", ev.Type, "title", ev.Title)
	}
}

// absolute resolves a relative link against the public URL. Relative links
// are dropped without one: they would be useless outside the UI.
func (n *Notifier) absolute(link string) string {
	if link == "" || strings.HasPrefix(link, "http://") || strings.HasPrefix(link, "https://") {
		return link
	}
	if n.publicURL == "" || !strings.HasPrefix(link, "/") {
		return ""
	}
	return n.publicURL + link
}

// Close stops accepting events and waits until the queued ones are
// delivered, or ctx is done.
func (n *Notifier) Close(ctx context.Context) {
	if n == nil {
		return
	}
	n.mu.Lock()
	if !n.closed {
		n.closed = true
		close(n.queue)
	}
	n.mu.Unlock()
	select {
	case <-n.done:
	case <-ctx.Done():
		n.cancel()
		<-n.done
	}
}

func (n *Notifier) run() {
	defer close(n.done)
	for ev := range n.queue {
		var wg sync.WaitGroup
		for _, s := range n.sinks {
			wg.Go(func() { n.deliver(s, ev) })
		}
		wg.Wait()
	}
}

// deliver sends ev to s, retrying with exponential backoff.
func (n *Notifier) deliver(s Sink, ev Event) {
	var err error
	attempt := 0
	for attempt < n.attempts {
		if attempt > 0 {
			select {
			case <-time.After(n.backoff << (attempt - 1)):
			case <-n.ctx.Done():
				err = errors.Join(err, n.ctx.Err())
				attempt = n.attempts
				continue
			}
		}
		attempt++
		ctx, cancel := context.WithTimeout(n.ctx, n.timeout)
		err = s.Send(ctx, ev)
		cancel()
		if err == nil {
			n.log.Debug("notification delivered", "sink", s.Name(), "type", ev.Type)
			return
		}
		if errors.Is(err, errPermanent) {
			break
		}
	}
	n.log.Warn("delivering notification failed", "sink", s.Name(), "type", ev.Type, "attempts", attempt, "err", err)
}

// errPermanent marks errors that retrying will not fix, such as a 4xx answer.
var errPermanent = errors.New("permanent")

type permanentError struct{ err error }

func (e permanentError) Error() string        { return e.err.Error() }
func (e permanentError) Is(target error) bool { return target == errPermanent }
func (e permanentError) Unwrap() error        { return e.err }

// defaultClient is shared by the sinks: no redirects (a webhook does not
// redirect, and following one could leak the payload).
var defaultClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// postJSON POSTs body to target. Its errors never contain the URL, which
// holds the webhook's secret.
func postJSON(ctx context.Context, c *http.Client, target string, header http.Header, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return permanentError{errors.New("invalid webhook URL")}
	}
	addHeaders(req.Header, header)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "fluxcd-ui")
	res, err := c.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			return fmt.Errorf("%s request: %w", ue.Op, ue.Err)
		}
		return errors.New("request failed")
	}
	defer res.Body.Close()
	snippet, _ := io.ReadAll(io.LimitReader(res.Body, 256))
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return nil
	}
	err = fmt.Errorf("answered %s", res.Status)
	if s := strings.TrimSpace(string(snippet)); s != "" {
		err = fmt.Errorf("answered %s: %s", res.Status, truncate(s, 200))
	}
	if res.StatusCode >= 400 && res.StatusCode < 500 && res.StatusCode != http.StatusTooManyRequests && res.StatusCode != http.StatusRequestTimeout {
		return permanentError{err}
	}
	return err
}

func addHeaders(dst, src http.Header) {
	for k, vs := range src {
		for _, v := range vs {
			dst.Add(k, v)
		}
	}
}

// marshal encodes v as JSON without escaping HTML characters, which chat
// services would show literally.
func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// checkURL validates a sink URL without echoing it in errors.
func checkURL(what, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid %s URL: want http(s)://host/...", what)
	}
	return nil
}
