package gateway

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net/url"
	"sync/atomic"
	"time"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"github.com/autostream/autostream/internal/codec"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/simulator"
	"github.com/autostream/autostream/internal/tlsutil"
	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
)

// CommandPublisher abstracts MQTT v5 remote command publishing for testability.
type CommandPublisher interface {
	PublishCommand(ctx context.Context, cmd *autostreamv1.VehicleCommand, ttlSeconds uint32) error
	IsConnected() bool
	Close(ctx context.Context) error
}

// MQTTCommandPublisher publishes QoS 1 Protobuf commands with MQTT v5 Message Expiry Interval
// to EMQX over TLS 1.3 mTLS authenticated as CN=autostream-api-gateway.
type MQTTCommandPublisher struct {
	cm        *autopaho.ConnectionManager
	connected atomic.Bool
	logger    *slog.Logger
}

// MQTTPublisherConfig configures the API Gateway's mTLS MQTT v5 connection to EMQX.
type MQTTPublisherConfig struct {
	BrokerURL  string
	ServerName string
	CAFile     string
	CertFile   string
	KeyFile    string
	ClientID   string
}

// NewMQTTCommandPublisher connects the API Gateway to EMQX over strict TLS 1.3 mTLS.
func NewMQTTCommandPublisher(ctx context.Context, cfg MQTTPublisherConfig, logger *slog.Logger) (*MQTTCommandPublisher, error) {
	u, err := url.Parse(cfg.BrokerURL)
	if err != nil {
		return nil, fmt.Errorf("parse mqtt broker url: %w", err)
	}
	tlsCfg, err := tlsutil.NewClientMTLSConfig(cfg.CAFile, cfg.CertFile, cfg.KeyFile, cfg.ServerName)
	if err != nil {
		return nil, fmt.Errorf("load api-gateway mTLS config: %w", err)
	}
	return newMQTTPublisherWithTLS(ctx, u, tlsCfg, cfg.ClientID, logger)
}

func newMQTTPublisherWithTLS(ctx context.Context, brokerURL *url.URL, tlsCfg *tls.Config, clientID string, logger *slog.Logger) (*MQTTCommandPublisher, error) {
	if clientID == "" {
		clientID = "autostream-api-gateway"
	}
	pub := &MQTTCommandPublisher{logger: logger}

	cliCfg := autopaho.ClientConfig{
		ServerUrls:                    []*url.URL{brokerURL},
		TlsCfg:                        tlsCfg,
		KeepAlive:                     30,
		CleanStartOnInitialConnection: true,
		ReconnectBackoff: func(attempt int) time.Duration {
			return simulator.ExponentialBackoffWithJitter(attempt, 500*time.Millisecond, 15*time.Second)
		},
		OnConnectionUp: func(_ *autopaho.ConnectionManager, _ *paho.Connack) {
			pub.connected.Store(true)
			logger.Info("api-gateway connected to EMQX over mTLS", "broker", brokerURL.String())
		},
		OnConnectionDown: func() bool {
			pub.connected.Store(false)
			logger.Warn("api-gateway disconnected from EMQX")
			return true
		},
		OnConnectError: func(err error) {
			logger.Warn("api-gateway EMQX mTLS connect error", "error", err)
		},
		ClientConfig: paho.ClientConfig{
			ClientID: clientID,
		},
	}

	cm, err := autopaho.NewConnection(ctx, cliCfg)
	if err != nil {
		return nil, fmt.Errorf("initialize autopaho gateway connection: %w", err)
	}
	pub.cm = cm
	return pub, nil
}

// IsConnected returns whether the gateway currently has an active mTLS session with EMQX.
func (p *MQTTCommandPublisher) IsConnected() bool {
	return p.connected.Load()
}

// PublishCommand serializes VehicleCommand to binary Protobuf and publishes with QoS 1
// and MQTT v5 Message Expiry Interval (TTL = 30s) plus W3C traceparent user properties (RF-12, RNF-02, RNF-08).
func (p *MQTTCommandPublisher) PublishCommand(ctx context.Context, cmd *autostreamv1.VehicleCommand, ttlSeconds uint32) error {
	payload, err := codec.MarshalCommand(cmd)
	if err != nil {
		return fmt.Errorf("marshal vehicle command protobuf: %w", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.cm.AwaitConnection(waitCtx); err != nil {
		return fmt.Errorf("emqx broker unavailable: %w", err)
	}

	userProps := observability.InjectMQTTTrace(ctx, paho.UserProperties{
		{Key: "command_id", Value: cmd.GetCommandId()},
		{Key: "vin", Value: cmd.GetVin()},
		{Key: "action", Value: cmd.GetAction()},
	})

	expiry := ttlSeconds
	topic := fmt.Sprintf("vehicles/%s/commands", cmd.GetVin())
	_, err = p.cm.Publish(waitCtx, &paho.Publish{
		Topic:   topic,
		QoS:     1,
		Payload: payload,
		Properties: &paho.PublishProperties{
			ContentType:   "application/x-protobuf",
			MessageExpiry: &expiry,
			User:          userProps,
		},
	})
	if err != nil {
		return fmt.Errorf("publish command to %s: %w", topic, err)
	}
	return nil
}

// Close disconnects cleanly from EMQX.
func (p *MQTTCommandPublisher) Close(ctx context.Context) error {
	if p.cm == nil {
		return nil
	}
	return p.cm.Disconnect(ctx)
}
