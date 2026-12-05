// Command source-nats is OrkStack's first-party event-source image for NATS
// JetStream (docs/EVENT_SOURCE_IMAGES.md, images/source-nats/README.md): one
// durable pull consumer, one message a lane, a lease kept with
// in-progress acknowledgements, and the consumer's own MaxDeliver as the
// dead-letter bound. It keeps the same public contract as any third-party
// image (AGENTS.md §9).
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/orkstack/orkstack/images/sources/internal/lane"
)

// config is the source's with: (images/source-nats/service.ork.yaml).
type config struct {
	URL            string   `json:"url"`
	Stream         string   `json:"stream"`
	Consumer       string   `json:"consumer"`
	Subject        string   `json:"subject"`
	MaxDeliver     *float64 `json:"max_deliver"`
	AckWaitSeconds *float64 `json:"ack_wait_seconds"`
}

func main() {
	c, err := lane.ReadContext("")
	if err != nil {
		fmt.Fprintln(os.Stderr, "source-nats:", err)
		os.Exit(1)
	}
	b := &broker{}
	var cfg config
	if err := lane.ReadConfig(c, &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "source-nats:", err)
		b.fatal = &lane.Health{Fatal: true, Reason: "CONFIG_INVALID", Field: "with"}
	} else if f := b.init(c, cfg); f != nil {
		b.fatal = f
	}
	os.Exit(lane.Run(c, b, os.Stderr))
}

type broker struct {
	cfg        config
	durable    string
	maxDeliver int
	ackWait    time.Duration

	// fatal is a configuration that can never work: reported, never exited on.
	fatal *lane.Health

	nc *nats.Conn
	js jetstream.JetStream

	mu       sync.Mutex
	consumer jetstream.Consumer
}

func invalid(field string) *lane.Health {
	return &lane.Health{Fatal: true, Reason: "CONFIG_INVALID", Field: field}
}

// whole is v as an int when it is a whole number within [lo, hi].
func whole(v *float64, d, lo, hi int) (int, bool) {
	if v == nil {
		return d, true
	}
	if *v != math.Trunc(*v) || *v < float64(lo) || *v > float64(hi) {
		return 0, false
	}
	return int(*v), true
}

func (b *broker) init(c *lane.Context, cfg config) *lane.Health {
	b.cfg = cfg
	if strings.TrimSpace(cfg.URL) == "" {
		return invalid("url")
	}
	if strings.TrimSpace(cfg.Stream) == "" {
		return invalid("stream")
	}
	var ok bool
	if b.maxDeliver, ok = whole(cfg.MaxDeliver, 5, 2, 100); !ok {
		return invalid("max_deliver")
	}
	wait, ok := whole(cfg.AckWaitSeconds, 60, 5, 43200)
	if !ok {
		return invalid("ack_wait_seconds")
	}
	b.ackWait = time.Duration(wait) * time.Second
	b.durable = cfg.Consumer
	if b.durable == "" {
		// One consumer for every instance of the source and no other:
		// eventSource.key names the source across the deployment.
		sum := sha256.Sum256([]byte(c.EventSource.Key))
		b.durable = "orkstack-" + hex.EncodeToString(sum[:8])
	}
	auth, err := credentials(c)
	if err != nil {
		fmt.Fprintln(os.Stderr, "source-nats:", err)
		return invalid("secrets")
	}
	opts := append([]nats.Option{
		nats.Name("orkstack-source " + c.Instance.Key),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
	}, auth...)
	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		fmt.Fprintln(os.Stderr, "source-nats:", err)
		return invalid("url")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return invalid("url")
	}
	b.nc, b.js = nc, js
	return nil
}

// credentials reads the source's declared secrets: creds (a .creds file),
// token, or user and password. None is a server that asks for none.
func credentials(c *lane.Context) ([]nats.Option, error) {
	if creds, ok, err := lane.Secret(c, "creds"); err != nil {
		return nil, err
	} else if ok {
		jwt, seed, err := splitCreds(creds)
		if err != nil {
			return nil, err
		}
		return []nats.Option{nats.UserJWTAndSeed(jwt, seed)}, nil
	}
	if tok, ok, err := lane.Secret(c, "token"); err != nil {
		return nil, err
	} else if ok {
		return []nats.Option{nats.Token(strings.TrimSpace(tok))}, nil
	}
	user, uok, err := lane.Secret(c, "user")
	if err != nil {
		return nil, err
	}
	pass, pok, err := lane.Secret(c, "password")
	if err != nil {
		return nil, err
	}
	switch {
	case uok && pok:
		return []nats.Option{nats.UserInfo(strings.TrimSpace(user), strings.TrimSpace(pass))}, nil
	case uok || pok:
		return nil, errors.New("the secrets user and password are declared together")
	}
	return nil, nil
}

// splitCreds reads a NATS .creds file's JWT and seed blocks.
func splitCreds(creds string) (string, string, error) {
	block := func(kind string) string {
		i := strings.Index(creds, "-----BEGIN "+kind)
		if i < 0 {
			return ""
		}
		rest := creds[i:]
		nl := strings.Index(rest, "\n")
		if nl < 0 {
			return ""
		}
		rest = rest[nl+1:]
		if end := strings.Index(rest, "------END"); end >= 0 {
			rest = rest[:end]
		}
		return strings.TrimSpace(rest)
	}
	jwt, seed := block("NATS USER JWT"), block("USER NKEY SEED")
	if jwt == "" || seed == "" {
		return "", "", errors.New("the secret creds is not a NATS credentials file")
	}
	return jwt, seed, nil
}

// bind finds the consumer, creating the source's own when with: names none.
func (b *broker) bind(ctx context.Context) (jetstream.Consumer, *lane.Health) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.consumer != nil {
		return b.consumer, nil
	}
	stream, err := b.js.Stream(ctx, b.cfg.Stream)
	if err != nil {
		return nil, failure(err, "stream")
	}
	var cons jetstream.Consumer
	if b.cfg.Consumer != "" {
		cons, err = stream.Consumer(ctx, b.cfg.Consumer)
	} else {
		cons, err = stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
			Durable:       b.durable,
			Description:   "OrkStack event source",
			FilterSubject: b.cfg.Subject,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       b.ackWait,
			MaxDeliver:    b.maxDeliver,
			DeliverPolicy: jetstream.DeliverAllPolicy,
		})
	}
	if err != nil {
		return nil, failure(err, "consumer")
	}
	b.consumer = cons
	return cons, nil
}

// failure turns a broker error into the status's reason.
func failure(err error, field string) *lane.Health {
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound), errors.Is(err, jetstream.ErrConsumerNotFound):
		return &lane.Health{Reason: "OBJECT_MISSING"}
	case errors.Is(err, nats.ErrAuthorization), errors.Is(err, nats.ErrPermissionViolation),
		strings.Contains(strings.ToLower(err.Error()), "permission"):
		return &lane.Health{Reason: "NOT_AUTHORIZED"}
	case errors.Is(err, jetstream.ErrInvalidStreamName), errors.Is(err, jetstream.ErrInvalidConsumerName):
		return &lane.Health{Reason: "OBJECT_INVALID", Field: field}
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && apiErr.Code == 400 {
		// The server refused the consumer as configured (a filter outside
		// the stream, a setting another consumer of that name holds).
		return &lane.Health{Reason: "OBJECT_INVALID", Field: field}
	}
	return &lane.Health{Reason: "UNREACHABLE"}
}

func (b *broker) Health(ctx context.Context) lane.Health {
	if b.fatal != nil {
		return *b.fatal
	}
	with := func(f *lane.Health) lane.Health { f.Info = unknownInfo(); return *f }
	if !b.nc.IsConnected() {
		return with(&lane.Health{Reason: "UNREACHABLE"})
	}
	cons, fail := b.bind(ctx)
	if fail != nil {
		return with(fail)
	}
	ci, err := cons.Info(ctx)
	if err != nil {
		b.mu.Lock()
		b.consumer = nil // found again next time: it may have been deleted
		b.mu.Unlock()
		return with(failure(err, "consumer"))
	}
	stream, err := b.js.Stream(ctx, b.cfg.Stream)
	if err != nil {
		return with(failure(err, "stream"))
	}
	si := stream.CachedInfo()
	h := lane.Health{Info: unknownInfo()}
	h.Info.Object = "jetstream:" + b.cfg.Stream + "/" + ci.Name
	h.Info.LeaseSeconds = int64(ci.Config.AckWait / time.Second)
	h.Info.MaxDeliveries = int64(ci.Config.MaxDeliver)
	h.Info.MessageLimitBytes = int64(si.Config.MaxMsgSize)
	if h.Info.MessageLimitBytes <= 0 {
		h.Info.MessageLimitBytes = b.nc.MaxPayload()
	}
	h.Info.RetentionSeconds = int64(si.Config.MaxAge / time.Second)
	h.Info.Pending = int64(ci.NumPending)
	h.Info.Unacknowledged = int64(ci.NumAckPending)
	h.Info.Redelivered = int64(ci.NumRedelivered)
	h.Info.WaitingPulls = int64(ci.NumWaiting)
	switch {
	case ci.Config.AckPolicy != jetstream.AckExplicitPolicy:
		h.Reason, h.Field = "OBJECT_INVALID", "consumer"
	case ci.Config.MaxDeliver <= 0:
		h.Reason = "NO_DEAD_LETTER"
	case ci.Config.MaxDeliver < 2 || ci.Config.MaxDeliver > 100:
		h.Reason, h.Field = "OBJECT_INVALID", "consumer"
	case h.Info.MessageLimitBytes <= 0:
		h.Reason = "MESSAGE_LIMIT"
	default:
		h.OK = true
		if ci.Config.MaxDeliver < 3 {
			h.Warnings = append(h.Warnings, "DELIVERY_LIMIT_LOW")
		}
	}
	return h
}

func unknownInfo() lane.BrokerInfo {
	i := lane.BrokerInfo{Pending: -1, Unacknowledged: -1, Redelivered: -1, WaitingPulls: -1}
	i.DeadLetter.Depth = -1
	return i
}

func (b *broker) Receive(ctx context.Context, _, _ time.Duration) (lane.Delivery, error) {
	cons, fail := b.bind(ctx)
	if fail != nil {
		return nil, &lane.Error{Kind: lane.KindTransient, Code: fail.Reason}
	}
	// ctx carries the poll's wait: the pull ends with it, or at a stop.
	msg, err := cons.Next(jetstream.FetchContext(ctx))
	switch {
	case err == nil:
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.Is(err, nats.ErrTimeout):
		return nil, nil
	case errors.Is(err, nats.ErrNoResponders), errors.Is(err, nats.ErrConnectionClosed), errors.Is(err, nats.ErrDisconnected):
		return nil, &lane.Error{Kind: lane.KindTransient, Code: "unreachable", Err: err}
	default:
		return nil, &lane.Error{Kind: lane.KindRefused, Code: code(err), Err: err}
	}
	md, err := msg.Metadata()
	if err != nil {
		// Not a JetStream message: never handed over, given back.
		if nerr := msg.Nak(); nerr != nil {
			err = fmt.Errorf("%w; giving it back failed too: %v", err, nerr)
		}
		return nil, &lane.Error{Kind: lane.KindLocal, Code: "no-metadata", Err: err}
	}
	seq := strconv.FormatUint(md.Sequence.Stream, 10)
	m := lane.Message{
		ID:            "jetstream:" + md.Stream + ":" + seq,
		Body:          msg.Data(),
		Subject:       msg.Subject(),
		Attributes:    map[string][]string(msg.Headers()),
		PublishedAt:   md.Timestamp,
		DeliveryCount: int64(md.NumDelivered),
		Broker:        map[string]string{"stream": md.Stream, "streamSequence": seq, "consumer": md.Consumer},
	}
	return &delivery{msg: msg, m: m}, nil
}

func (b *broker) LeaseEvery() time.Duration {
	b.mu.Lock()
	cons := b.consumer
	b.mu.Unlock()
	if cons != nil {
		if ci := cons.CachedInfo(); ci != nil && ci.Config.AckWait > 0 {
			return ci.Config.AckWait / 3
		}
	}
	return b.ackWait / 3
}

func (b *broker) Close() {
	if b.nc != nil {
		b.nc.Close()
	}
}

type delivery struct {
	msg jetstream.Msg
	m   lane.Message
}

func (d *delivery) Message() lane.Message { return d.m }

func (d *delivery) Extend(context.Context) error { return d.msg.InProgress() }

func (d *delivery) Ack(ctx context.Context) error { return settleError(d.msg.DoubleAck(ctx)) }

// Release and Reject both give the message back with a negative
// acknowledgement, which spends one delivery: the consumer's MaxDeliver is
// the bound past which JetStream stops delivering it.
func (d *delivery) Release(_ context.Context, delay time.Duration) error {
	if delay > 0 {
		return settleError(d.msg.NakWithDelay(delay))
	}
	return settleError(d.msg.Nak())
}

func (d *delivery) Reject(ctx context.Context, delay time.Duration) error {
	return d.Release(ctx, delay)
}

func settleError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, jetstream.ErrMsgAlreadyAckd), errors.Is(err, jetstream.ErrMsgNotBound):
		return &lane.Error{Kind: lane.KindLeaseLost, Code: code(err), Err: err}
	case errors.Is(err, nats.ErrTimeout), errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrConnectionClosed):
		return &lane.Error{Kind: lane.KindTransient, Code: "timeout", Err: err}
	}
	return &lane.Error{Kind: lane.KindRefused, Code: code(err), Err: err}
}

// code is a short code for the broker's error, as its words.
func code(err error) string {
	return strings.TrimPrefix(err.Error(), "nats: ")
}
