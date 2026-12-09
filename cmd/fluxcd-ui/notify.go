package main

import (
	"cmp"
	"context"
	"flag"
	"log/slog"
	"os"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/notify"
)

// notifyConfig configures notifications to chat, webhooks and Flux.
type notifyConfig struct {
	slackURL     string
	teamsURL     string
	webhookURL   string
	webhookToken string
	fluxURL      string
	events       string
	diagnoses    bool
	publicURL    string
}

func registerNotifyFlags(c *notifyConfig) {
	flag.StringVar(&c.slackURL, "notify-slack-webhook-url", os.Getenv("NOTIFY_SLACK_WEBHOOK_URL"), "Slack incoming webhook URL to notify (or NOTIFY_SLACK_WEBHOOK_URL env)")
	flag.StringVar(&c.teamsURL, "notify-teams-webhook-url", os.Getenv("NOTIFY_TEAMS_WEBHOOK_URL"), "Microsoft Teams Workflows (or Office 365 connector) webhook URL to notify (or NOTIFY_TEAMS_WEBHOOK_URL env)")
	flag.StringVar(&c.webhookURL, "notify-webhook-url", os.Getenv("NOTIFY_WEBHOOK_URL"), "URL to POST every notification to as JSON (or NOTIFY_WEBHOOK_URL env)")
	flag.StringVar(&c.webhookToken, "notify-webhook-token", os.Getenv("NOTIFY_WEBHOOK_TOKEN"), "bearer token for --notify-webhook-url (or NOTIFY_WEBHOOK_TOKEN env)")
	flag.StringVar(&c.fluxURL, "notify-flux-url", os.Getenv("NOTIFY_FLUX_URL"), "event receiver of Flux's notification-controller, so that Flux Alerts route notifications about Flux objects (e.g. "+notify.DefaultFluxURL+")")
	flag.StringVar(&c.events, "notify-events", "", "comma-separated notification event types to send (default all): freeze, unfreeze, promotion, promotion-failed, request, approval, rejection, auto-promotion, verification-passed, verification-failed, rollback, diagnosis, recovered")
	flag.BoolVar(&c.diagnoses, "notify-diagnoses", true, "watch Kustomizations and HelmReleases and notify when one starts failing (diagnosis) or recovers, when a notification sink is set")
	flag.StringVar(&c.publicURL, "public-url", "", "external base URL of fluxcd-ui for links in notifications (default: --oidc-public-url)")
}

// newNotifier builds the Notifier of the configured sinks; it is nil when
// there is none.
func newNotifier(c notifyConfig, oidcPublicURL string, log *slog.Logger) (*notify.Notifier, error) {
	var sinks []notify.Sink
	add := func(s notify.Sink, err error) error {
		if err == nil {
			sinks = append(sinks, s)
		}
		return err
	}
	if c.slackURL != "" {
		if err := add(notify.NewSlackSink(c.slackURL)); err != nil {
			return nil, err
		}
	}
	if c.teamsURL != "" {
		if err := add(notify.NewTeamsSink(c.teamsURL)); err != nil {
			return nil, err
		}
	}
	if c.webhookURL != "" {
		if err := add(notify.NewWebhookSink(c.webhookURL, c.webhookToken)); err != nil {
			return nil, err
		}
	}
	if c.fluxURL != "" {
		if err := add(notify.NewFluxSink(c.fluxURL, os.Getenv("POD_NAME"))); err != nil {
			return nil, err
		}
	}
	n, err := notify.New(notify.Options{
		Sinks:     sinks,
		Events:    splitCSV(c.events),
		PublicURL: cmp.Or(c.publicURL, oidcPublicURL),
		Log:       log,
	})
	if err != nil {
		return nil, err
	}
	if n != nil {
		log.Info("notifications enabled", "sinks", n.Sinks(), "diagnoses", c.diagnoses)
	}
	return n, nil
}

// startNotifyWatcher watches the fleet for failing objects, when enabled.
func startNotifyWatcher(ctx context.Context, c notifyConfig, mgr *cluster.Manager, n *notify.Notifier, log *slog.Logger) {
	if n == nil || !c.diagnoses || mgr == nil {
		return
	}
	go notify.NewWatcher(mgr, n, notify.WatcherOptions{Log: log}).Run(ctx)
}
