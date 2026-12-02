//go:build integration

package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// stormGap is the storm's wait between two requests: about fifty a second,
// and no more, since the store is shared.
const stormGap = 20 * time.Millisecond

// storm is a party holding an Orker's storage credential that lists and reads
// one run's records over and over, about fifty requests a second, through the Orker's own
// scoped proxy. Its requests a second are what the store's throttle sees.
type storm struct {
	mu       sync.Mutex
	answered int
	ended    bool
	stop     context.CancelFunc
	done     sync.WaitGroup
}

// newStormClient is an S3 client of the Orker's proxy, with the stack's
// storage credential.
func newStormClient(t *testing.T, s *identityStack) *s3.Client {
	t.Helper()
	cfg := artifacts.ConfigFromEnv()
	awsCfg, err := awsconfig.LoadDefaultConfig(s.ctx,
		awsconfig.WithRegion(cfg.S3Region),
		awsconfig.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
		awsconfig.WithResponseChecksumValidation(aws.ResponseChecksumValidationWhenRequired),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.S3AccessKey, cfg.S3SecretKey, cfg.S3SessionToken)),
	)
	must.OKf(t, err, "load aws config")
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(s.proxy.URL)
		o.UsePathStyle = true
	})
}

// startStorm lists and reads run's records until the storm is stopped.
func startStorm(s *identityStack, client *s3.Client, run string) *storm {
	ctx, stop := context.WithCancel(s.ctx)
	st := &storm{stop: stop}
	bucket, prefix := artifacts.ConfigFromEnv().S3Bucket, artifacts.AttestedPrefix+"/default/"+run+"/"
	st.done.Go(func() {
		for ctx.Err() == nil {
			out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)})
			time.Sleep(stormGap)
			if err != nil {
				continue
			}
			st.note()
			for _, o := range out.Contents {
				if got, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: o.Key}); err == nil {
					_ = got.Body.Close()
					st.note()
				}
				time.Sleep(stormGap)
			}
		}
	})
	return st
}

// note counts a request the store answered.
func (st *storm) note() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.answered++
}

// live says the storm has not been ended: while it is, the store throttles
// the engine's reads of its run's records. The throttle is the test's
// decision, held until the test has seen the reads it is about refused,
// never a rate measured on the wall clock, which a slow runner keeps low.
func (st *storm) live() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return !st.ended
}

// served is how many of the storm's requests the store answered.
func (st *storm) served() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.answered
}

func (st *storm) end() {
	st.mu.Lock()
	st.ended = true
	st.mu.Unlock()
	st.stop()
	st.done.Wait()
}
