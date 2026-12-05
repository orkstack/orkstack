// Package lane is the event-source profile of the Orker Service Contract
// (docs/ORKER_SERVICE_CONTRACT.md, docs/EVENT_SOURCE_IMAGES.md), written
// from those two documents alone: files read and files written, and
// nothing of OrkStack's code. The first-party source images
// (cmd/source-nats, cmd/source-sqs) each supply a Broker; this package
// keeps the conversation with the Orker, the status, the beat and the stop.
//
// It is the same contract any third-party image keeps (AGENTS.md §9): no
// SDK, no privileged path, only the two mounts.
package lane

import (
	json "encoding/json/v2"
	"fmt"
	"os"
	"time"
)

// Default paths, used where service.json names none.
const (
	defaultServiceFile = "/orkstack/input/service.json"
	defaultConfig      = "/orkstack/input/config.json"
	defaultSecrets     = "/orkstack/input/secrets"
	defaultAsk         = "/orkstack/service/ask"
	defaultAnswer      = "/orkstack/service/answer"
)

// Limits are the bounds and deadlines the Orker keeps, from service.json.
type Limits struct {
	StatusSeconds      int   `json:"statusSeconds"`
	StartupSeconds     int   `json:"startupSeconds"`
	StopSeconds        int   `json:"stopSeconds"`
	AliveSeconds       int   `json:"aliveSeconds"`
	OrphanSeconds      int   `json:"orphanSeconds"`
	MaxBodyBytes       int64 `json:"maxBodyBytes"`
	MaxAttributesBytes int64 `json:"maxAttributesBytes"`
	PollWaitSeconds    int   `json:"pollWaitSeconds"`
	AnswerSeconds      int   `json:"answerSeconds"`
	SettleSeconds      int   `json:"settleSeconds"`
	HoldSeconds        int   `json:"holdSeconds"`
}

// Context is input/service.json: the parts of it a source image reads.
type Context struct {
	SchemaVersion int `json:"schemaVersion"`
	Lanes         int `json:"lanes"`
	Instance      struct {
		Index int    `json:"index"`
		Of    int    `json:"of"`
		Key   string `json:"key"`
		Run   string `json:"run"`
	} `json:"instance"`
	EventSource struct {
		ID       string `json:"id"`
		Name     string `json:"name"`
		Key      string `json:"key"`
		Delivery string `json:"delivery"`
	} `json:"eventSource"`
	Limits Limits `json:"limits"`
	Paths  struct {
		Config  string `json:"config"`
		Secrets string `json:"secrets"`
		Ask     string `json:"ask"`
		Answer  string `json:"answer"`
	} `json:"paths"`
}

// ReadContext reads service.json at path ("" for the contract's path),
// fills the paths it leaves out and holds the numbers the runner depends
// on to floors, so a missing field never becomes a zero deadline.
func ReadContext(path string) (*Context, error) {
	if path == "" {
		path = defaultServiceFile
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the service context: %w", err)
	}
	var c Context
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("the service context %s does not parse: %w", path, err)
	}
	if c.SchemaVersion > 1 {
		return nil, fmt.Errorf("the service context is schemaVersion %d; this image reads 1", c.SchemaVersion)
	}
	def := func(s *string, d string) {
		if *s == "" {
			*s = d
		}
	}
	def(&c.Paths.Config, defaultConfig)
	def(&c.Paths.Secrets, defaultSecrets)
	def(&c.Paths.Ask, defaultAsk)
	def(&c.Paths.Answer, defaultAnswer)
	floor := func(n *int, d int) {
		if *n <= 0 {
			*n = d
		}
	}
	floor(&c.Lanes, 1)
	l := &c.Limits
	floor(&l.StatusSeconds, 30)
	floor(&l.StopSeconds, 20)
	floor(&l.OrphanSeconds, 60)
	floor(&l.PollWaitSeconds, 20)
	floor(&l.SettleSeconds, 30)
	floor(&l.HoldSeconds, 960)
	if l.MaxBodyBytes <= 0 {
		l.MaxBodyBytes = 1 << 20
	}
	if l.MaxAttributesBytes <= 0 {
		l.MaxAttributesBytes = 64 << 10
	}
	return &c, nil
}

func seconds(n int) time.Duration { return time.Duration(n) * time.Second }
