// Command source-sqs is OrkStack's first-party event-source image for Amazon
// SQS (docs/EVENT_SOURCE_IMAGES.md, images/source-sqs/README.md): one
// message a lane received with long polling, a lease kept with the
// message's visibility timeout, and the queue's redrive policy as the
// dead-letter bound. It keeps the same public contract as any third-party
// image (AGENTS.md §9).
package main

import (
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/orkstack/orkstack/images/sources/internal/lane"
)

// settings is the source's with: (images/source-sqs/service.ork.yaml).
type settings struct {
	QueueURL string `json:"queue_url"`
	Region   string `json:"region"`
	Endpoint string `json:"endpoint"`
}

func main() {
	c, err := lane.ReadContext("")
	if err != nil {
		fmt.Fprintln(os.Stderr, "source-sqs:", err)
		os.Exit(1)
	}
	b := &broker{}
	var s settings
	if err := lane.ReadConfig(c, &s); err != nil {
		fmt.Fprintln(os.Stderr, "source-sqs:", err)
		b.fatal = invalid("with")
	} else if f := b.init(c, s); f != nil {
		b.fatal = f
	}
	os.Exit(lane.Run(c, b, os.Stderr))
}

func invalid(field string) *lane.Health {
	return &lane.Health{Fatal: true, Reason: "CONFIG_INVALID", Field: field}
}

type broker struct {
	queueURL  string
	queueName string
	client    *sqs.Client
	fatal     *lane.Health

	// lease is the visibility, in seconds, the lanes last asked for.
	lease atomic.Int64
}

func (b *broker) init(c *lane.Context, s settings) *lane.Health {
	b.lease.Store(60)
	b.queueURL = strings.TrimSpace(s.QueueURL)
	if !strings.HasPrefix(b.queueURL, "http://") && !strings.HasPrefix(b.queueURL, "https://") {
		return invalid("queue_url")
	}
	parts := strings.Split(strings.TrimRight(b.queueURL, "/"), "/")
	b.queueName = parts[len(parts)-1]
	if len(parts) < 4 || b.queueName == "" {
		return invalid("queue_url")
	}
	region := s.Region
	if region == "" {
		region = "us-east-1"
	}
	var vals [3]string
	var found [3]bool
	for i, name := range []string{"aws_access_key_id", "aws_secret_access_key", "aws_session_token"} {
		v, ok, err := lane.Secret(c, name)
		if err != nil {
			fmt.Fprintln(os.Stderr, "source-sqs:", err)
			return invalid("secrets")
		}
		vals[i], found[i] = strings.TrimSpace(v), ok
	}
	if !found[0] || !found[1] {
		// The image reads no ambient credential: no environment, no shared
		// file, no instance metadata. A source declares its keys.
		fmt.Fprintln(os.Stderr, "source-sqs: declare the secrets aws_access_key_id and aws_secret_access_key")
		return invalid("secrets")
	}
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion(region),
		config.WithSharedConfigFiles([]string{}),
		config.WithSharedCredentialsFiles([]string{}),
		config.WithEC2IMDSClientEnableState(imds.ClientDisabled),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(vals[0], vals[1], vals[2])),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "source-sqs:", err)
		return invalid("region")
	}
	b.client = sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		if s.Endpoint != "" {
			o.BaseEndpoint = aws.String(s.Endpoint)
		}
	})
	return nil
}

func unknownInfo() lane.BrokerInfo {
	i := lane.BrokerInfo{Pending: -1, Unacknowledged: -1, Redelivered: -1, WaitingPulls: -1}
	i.DeadLetter.Depth = -1
	return i
}

func (b *broker) Health(ctx context.Context) lane.Health {
	if b.fatal != nil {
		return *b.fatal
	}
	h := lane.Health{Info: unknownInfo()}
	out, err := b.client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(b.queueURL),
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameAll},
	})
	if err != nil {
		h.Reason = reason(err)
		if h.Reason == "OBJECT_INVALID" {
			h.Field = "queue_url"
		}
		return h
	}
	a := out.Attributes
	num := func(name string) int64 {
		n, err := strconv.ParseInt(a[name], 10, 64)
		if err != nil {
			return -1
		}
		return n
	}
	h.Info.Object = "sqs:" + a["QueueArn"]
	h.Info.LeaseSeconds = num("VisibilityTimeout")
	h.Info.MessageLimitBytes = num("MaximumMessageSize")
	h.Info.RetentionSeconds = num("MessageRetentionPeriod")
	h.Info.Pending = num("ApproximateNumberOfMessages")
	h.Info.Unacknowledged = num("ApproximateNumberOfMessagesNotVisible")
	var redrive struct {
		DeadLetterTargetArn string `json:"deadLetterTargetArn"`
		// SQS writes it as a string or a number.
		MaxReceiveCount jsontext.Value `json:"maxReceiveCount"`
	}
	if r := a["RedrivePolicy"]; r == "" || json.Unmarshal([]byte(r), &redrive) != nil || redrive.DeadLetterTargetArn == "" {
		h.Reason = "NO_DEAD_LETTER"
		return h
	}
	n, err := strconv.ParseInt(strings.Trim(string(redrive.MaxReceiveCount), `"`), 10, 64)
	if err != nil {
		h.Reason, h.Field = "OBJECT_INVALID", "queue_url"
		return h
	}
	h.Info.MaxDeliveries = n
	h.Info.DeadLetter.Name = redrive.DeadLetterTargetArn[strings.LastIndex(redrive.DeadLetterTargetArn, ":")+1:]
	h.Info.DeadLetter.Depth = b.depth(ctx, redrive.DeadLetterTargetArn)
	switch {
	case h.Info.MaxDeliveries < 2 || h.Info.MaxDeliveries > 100:
		h.Reason, h.Field = "OBJECT_INVALID", "queue_url"
	case h.Info.MessageLimitBytes <= 0:
		h.Reason = "MESSAGE_LIMIT"
	default:
		h.OK = true
		if h.Info.MaxDeliveries < 3 {
			h.Warnings = append(h.Warnings, "DELIVERY_LIMIT_LOW")
		}
	}
	return h
}

// depth is the dead-letter queue's message count, -1 when it cannot be read.
func (b *broker) depth(ctx context.Context, arn string) int64 {
	parts := strings.Split(arn, ":")
	if len(parts) < 6 {
		return -1
	}
	u, err := b.client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(parts[5]), QueueOwnerAWSAccountId: aws.String(parts[4])})
	if err != nil {
		return -1
	}
	name := types.QueueAttributeNameApproximateNumberOfMessages
	out, err := b.client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: u.QueueUrl, AttributeNames: []types.QueueAttributeName{name}})
	if err != nil {
		return -1
	}
	n, err := strconv.ParseInt(out.Attributes[string(name)], 10, 64)
	if err != nil {
		return -1
	}
	return n
}

// reason turns an SQS error into the status's reason.
func reason(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist":
			return "OBJECT_MISSING"
		case "AccessDenied", "AccessDeniedException", "InvalidClientTokenId", "SignatureDoesNotMatch", "UnrecognizedClientException":
			return "NOT_AUTHORIZED"
		case "InvalidAddress", "InvalidParameterValue":
			return "OBJECT_INVALID"
		}
	}
	return "UNREACHABLE"
}

func (b *broker) Receive(ctx context.Context, wait, lease time.Duration) (lane.Delivery, error) {
	visibility := min(max(int64(lease/time.Second), 1), 43200)
	b.lease.Store(visibility)
	out, err := b.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(b.queueURL),
		MaxNumberOfMessages: 1,
		// One second shorter than the lane's own wait, so SQS answers before
		// the request's context ends: a message SQS handed to an abandoned
		// request would stay invisible for the whole lease.
		WaitTimeSeconds:             int32(min(max(int64(wait/time.Second)-1, 0), 20)),
		VisibilityTimeout:           int32(visibility),
		MessageAttributeNames:       []string{"All"},
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameAll},
	})
	switch {
	case err == nil:
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return nil, nil
	default:
		return nil, stepError(err)
	}
	if len(out.Messages) == 0 {
		return nil, nil
	}
	msg := out.Messages[0]
	id := aws.ToString(msg.MessageId)
	m := lane.Message{
		ID:         "sqs:" + b.queueName + ":" + id,
		Body:       []byte(aws.ToString(msg.Body)),
		Attributes: map[string][]string{},
		Binary:     map[string][]byte{},
		Broker:     map[string]string{"queue": b.queueName, "messageId": id},
	}
	// Both are reported by SQS on every message and only described to the
	// Orker; a value that does not parse is left unreported (zero), never
	// guessed, and decides nothing: SQS's own redrive counts deliveries.
	sys := msg.Attributes
	if n, err := strconv.ParseInt(sys[string(types.MessageSystemAttributeNameApproximateReceiveCount)], 10, 64); err == nil {
		m.DeliveryCount = n
	}
	if ms, err := strconv.ParseInt(sys[string(types.MessageSystemAttributeNameSentTimestamp)], 10, 64); err == nil {
		m.PublishedAt = time.UnixMilli(ms)
	}
	for name, v := range msg.MessageAttributes {
		switch {
		case v.StringValue != nil:
			m.Attributes[name] = []string{*v.StringValue}
		case v.BinaryValue != nil:
			m.Binary[name] = v.BinaryValue
		}
	}
	return &delivery{b: b, receipt: msg.ReceiptHandle, m: m}, nil
}

func (b *broker) LeaseEvery() time.Duration { return time.Duration(b.lease.Load()) * time.Second / 3 }

func (b *broker) Close() {}

// stepError is an SQS error in the profile's words.
func stepError(err error) error {
	var api smithy.APIError
	if errors.As(err, &api) {
		c := api.ErrorCode()
		switch c {
		case "ReceiptHandleIsInvalid", "MessageNotInflight", "AWS.SimpleQueueService.MessageNotInflight":
			return &lane.Error{Kind: lane.KindLeaseLost, Code: c, Err: err}
		case "AccessDenied", "AccessDeniedException", "AWS.SimpleQueueService.NonExistentQueue",
			"QueueDoesNotExist", "InvalidClientTokenId", "SignatureDoesNotMatch":
			return &lane.Error{Kind: lane.KindRefused, Code: c, Err: err}
		}
		return &lane.Error{Kind: lane.KindTransient, Code: c, Err: err}
	}
	return &lane.Error{Kind: lane.KindTransient, Code: "unreachable", Err: err}
}

type delivery struct {
	b       *broker
	receipt *string
	m       lane.Message
}

func (d *delivery) Message() lane.Message { return d.m }

func (d *delivery) visibility(ctx context.Context, seconds int64) error {
	_, err := d.b.client.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          aws.String(d.b.queueURL),
		ReceiptHandle:     d.receipt,
		VisibilityTimeout: int32(min(max(seconds, 0), 43200)),
	})
	if err != nil {
		return stepError(err)
	}
	return nil
}

func (d *delivery) Extend(ctx context.Context) error { return d.visibility(ctx, d.b.lease.Load()) }

func (d *delivery) Ack(ctx context.Context) error {
	_, err := d.b.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(d.b.queueURL), ReceiptHandle: d.receipt})
	if err != nil {
		return stepError(err)
	}
	return nil
}

// Release and Reject both make the message visible again after delay: the
// receive that follows spends a delivery, and the queue's redrive policy
// moves it to its dead-letter queue at maxReceiveCount.
func (d *delivery) Release(ctx context.Context, delay time.Duration) error {
	return d.visibility(ctx, int64(delay/time.Second))
}

func (d *delivery) Reject(ctx context.Context, delay time.Duration) error {
	return d.visibility(ctx, int64(delay/time.Second))
}
