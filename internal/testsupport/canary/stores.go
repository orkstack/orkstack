package canary

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// maxObjectBytes bounds what InObjects reads of one object.
const maxObjectBytes = 64 << 20

// InObjects is every object of bucket under prefix (empty for all) that
// holds one of needles, one line each, naming the key and the needle. It
// reads every object whole with the client's own credential; an object
// larger than 64 MiB is an error, never half swept.
func InObjects(ctx context.Context, c *s3.Client, bucket, prefix string, needles ...string) ([]string, error) {
	var found []string
	pages := s3.NewListObjectsV2Paginator(c, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("canary: list %s/%s: %w", bucket, prefix, err)
		}
		for _, o := range page.Contents {
			key := aws.ToString(o.Key)
			obj, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			if err != nil {
				return nil, fmt.Errorf("canary: read %s: %w", key, err)
			}
			body, err := io.ReadAll(io.LimitReader(obj.Body, maxObjectBytes+1))
			obj.Body.Close()
			if err != nil {
				return nil, fmt.Errorf("canary: read %s: %w", key, err)
			}
			// A sweep that read part of an object would miss what lies past it.
			if len(body) > maxObjectBytes {
				return nil, fmt.Errorf("canary: %s is larger than the %d bytes the sweep reads", key, maxObjectBytes)
			}
			for _, n := range needles {
				if n != "" && strings.Contains(string(body), n) {
					found = append(found, fmt.Sprintf("object %s holds %q", key, n))
				}
			}
		}
	}
	return found, nil
}

// InText is where text, named where, holds one of needles: a process's log.
func InText(where, text string, needles ...string) []string {
	var found []string
	for _, n := range needles {
		if n != "" && strings.Contains(text, n) {
			found = append(found, fmt.Sprintf("%s holds %q", where, n))
		}
	}
	return found
}
