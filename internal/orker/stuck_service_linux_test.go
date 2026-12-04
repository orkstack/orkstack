package orker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// TestHostEventSource_AContainerTheRuntimeCannotStopThenCan: a runtime whose stop
// and removal hang (a stop that does not end the container, a removal that is
// refused: the fault a real daemon gives only by chance) ends the instance
// SERVICE_STOP_STUCK once its stop bound has passed, and from then this Orker
// says it is unfit and cordoned, takes no further instance and keeps what the
// stuck one holds. When the runtime recovers the container is removed, the
// cordon is lifted, and the Orker hosts an instance again. It covers
// 11-proof-plan.md §5's "a container the runtime cannot stop", the Orker's half.
func TestHostEventSource_AContainerTheRuntimeCannotStopThenCan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		r.rt.mu.Lock()
		r.rt.termExits = false
		r.rt.fail["remove"] = errors.New("removal in progress")
		r.rt.mu.Unlock()
		g := r.start()
		time.Sleep(3 * time.Second)
		g.cancel(context.Canceled)
		g.wantEnd("SERVICE_STOP_STUCK")
		if r.a.cordon.ServiceStuck() == nil {
			t.Fatal("the Orker takes services while a container is stuck")
		}
		if f := r.a.mayHost(); f == nil || f.Reason != "SERVICE_HOST_UNFIT" {
			t.Errorf("a stuck Orker takes an instance: %v", f)
		}
		d, err := r.a.DescribeOrker(t.Context())
		if err != nil || !d.GetCordoned() || d.GetServiceHost().GetFit() {
			t.Errorf("it does not say so: cordoned %v, %v, %v", d.GetCordoned(), d.GetServiceHost(), err)
		}
		// Progress control: it is asked to remove the container while it holds,
		// and the cordon stands for as long as the runtime refuses.
		r.a.retryRemovals(t.Context())
		if r.a.cordon.ServiceStuck() == nil {
			t.Fatal("the cordon ended while the container was there")
		}
		r.rt.mu.Lock()
		delete(r.rt.fail, "remove")
		r.rt.termExits = true
		r.rt.mu.Unlock()
		r.a.retryRemovals(t.Context())
		if r.a.cordon.ServiceStuck() != nil {
			t.Fatal("the cordon stands though the container is gone")
		}
		if f := r.a.mayHost(); f != nil {
			t.Errorf("the Orker takes no instance after the runtime recovered: %v", f)
		}
		leftNothing(t, r.rt.faultServiceRuntime, r.own)
	})
}
