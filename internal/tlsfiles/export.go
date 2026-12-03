package tlsfiles

// HoldALookForTest marks w as in the middle of a look that has not
// returned, started now. Only tests call it.
func (w *Watched[T]) HoldALookForTest() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.busy, w.busySince = true, w.o.Now()
}
