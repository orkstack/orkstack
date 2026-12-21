package onceper

import (
	"testing"
	"time"
)

func TestLimiter_AllowsOncePerKeyPerInterval(t *testing.T) {
	l := New(2, time.Hour)
	if !l.Allow("a") || l.Allow("a") {
		t.Fatal("the same key was allowed twice inside its interval")
	}
	if !l.Allow("b") {
		t.Fatal("a different key was suppressed")
	}
	if !l.Allow("c") {
		t.Fatal("another key was suppressed before the bound was reached")
	}
	var nilLimiter *Limiter
	if !nilLimiter.Allow("x") {
		t.Fatal("a nil limiter suppressed a key")
	}
}

func TestLimiter_RememberArmsOnlyWhatSucceeded(t *testing.T) {
	l := New(2, time.Hour)
	if l.Has("a") || !l.Allow("a") || !l.Has("a") {
		t.Fatal("Has does not follow Allow")
	}
	if l.Has("b") {
		t.Fatal("an unremembered key was reported as armed")
	}
	l.Remember("b")
	if !l.Has("b") || l.Allow("b") {
		t.Fatal("Remember did not start the key's interval")
	}
	var nilLimiter *Limiter
	if nilLimiter.Has("x") {
		t.Fatal("a nil limiter reported a key as armed")
	}
	nilLimiter.Remember("x") // must not panic
}
