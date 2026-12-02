// Package tlsfiles reads the certificate, key and token files OrkStack's
// TLS settings name, and keeps reading them: a file is re-read when its
// inode, size or modification time changes and once a minute in any case,
// checked as boot checks it, and adopted only when it passes, so a rotation
// needs no restart and a half-written file is never used. It never logs or
// returns a file's content. internal/temporalconn (the Temporal client's
// TLS and API key) and the API listener's TLS both read their files
// through it.
package tlsfiles

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"
)

// How often the files are looked at, and when a certificate's end is warned.
const (
	// statEvery is the least time between two looks at a file's stamp.
	statEvery = time.Second
	// RereadEvery re-reads a file whose stamp did not change: a replacement
	// within one second, at the same size, has the same stamp.
	RereadEvery = time.Minute
	// expiryWarnWithin and expiryWarnEvery: a certificate this close to its
	// end is warned about at most once a day.
	expiryWarnWithin = 7 * 24 * time.Hour
	expiryWarnEvery  = 24 * time.Hour
	// failureLogEvery: a refusal that stays is logged again this often.
	failureLogEvery = time.Hour
)

// Loaded is what a file decodes to; End is its certificates' earliest end,
// zero for a token.
type Loaded interface{ End() time.Time }

// Observer hears what the files did. Its methods must not block. setting is
// the setting that names the file, never its path.
type Observer interface {
	// FileReloaded reports a re-read after boot, adopted (ok) or refused.
	FileReloaded(setting string, ok bool)
	// CertificateLoaded reports the end of the certificates a file holds:
	// the earliest of them.
	CertificateLoaded(setting string, notAfter time.Time)
}

// Options are what Watch needs beside the files.
type Options struct {
	Logger   *slog.Logger
	Observer Observer
	// Now is the clock that paces re-reads and expiry warnings; nil means
	// time.Now. A certificate's validity is always judged on the real clock.
	Now func() time.Time
	// Subject begins every log line, naming what the files are for
	// ("temporal TLS", "API TLS").
	Subject string
	// Refuse makes the error for a refusal of one setting; nil makes a
	// *SettingError.
	Refuse func(setting, reason string) error
}

// SettingError is a refusal of one setting. Its reason never holds a file's
// content.
type SettingError struct {
	Setting string
	Reason  string
}

func (e *SettingError) Error() string { return e.Setting + ": " + e.Reason }

// WithDefaults fills what o leaves unset.
func (o Options) WithDefaults() Options {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Observer == nil {
		o.Observer = nopObserver{}
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Subject == "" {
		o.Subject = "TLS"
	}
	if o.Refuse == nil {
		o.Refuse = func(setting, reason string) error { return &SettingError{Setting: setting, Reason: reason} }
	}
	return o
}

type nopObserver struct{}

func (nopObserver) FileReloaded(string, bool)           {}
func (nopObserver) CertificateLoaded(string, time.Time) {}

// Watched is one credential read from one or more files (a certificate and
// its key are one), re-read when a file's stamp changes and once a minute in
// any case. A re-read is checked as boot checks it; one that fails keeps the
// last good value. The value is read under the mutex: current is called from
// a TLS handshake or once per Temporal call, and holds the lock for a stat at
// most once a second.
type Watched[T Loaded] struct {
	setting  string   // the one a metric and a log line name
	settings []string // the setting that names each path
	paths    []string
	load     func([][]byte) (T, error)
	o        Options

	mu        sync.Mutex
	value     T
	checkedAt time.Time   // the last look at the stamps
	attempt   fingerprint // the stamps of the last read, good or not
	attemptAt time.Time
	failure   string    // the last refusal logged, so it is logged once an hour
	failedAt  time.Time // when it was logged
	busySince time.Time // when the look under way began
	stuckSaid bool      // that look's being stuck has been logged
	digest    [32]byte  // the adopted files' bytes: a re-read of the same is no reload
	busy      bool      // a look or a read is under way, outside the lock
	warnedAt  time.Time // the last expiry warning
}

// Watch reads the files for the first time, as boot does: a failure is the
// caller's refusal to start. settings[i] is the setting that names paths[i];
// the first names the credential in a metric and a log line.
func Watch[T Loaded](o Options, settings, paths []string, load func([][]byte) (T, error)) (*Watched[T], error) {
	o = o.WithDefaults()
	if len(settings) != len(paths) || len(paths) == 0 {
		return nil, fmt.Errorf("tlsfiles: %d settings for %d files", len(settings), len(paths))
	}
	w := &Watched[T]{setting: settings[0], settings: settings, paths: paths, load: load, o: o}
	now := o.Now()
	fp := stampsOf(paths)
	value, digest, err := w.read()
	if err != nil {
		return nil, err
	}
	w.value, w.digest, w.attempt, w.attemptAt, w.checkedAt = value, digest, fp, now, now
	report := w.adopted(now)
	report = append(report, w.warnExpiry(now)...)
	report.run()
	return w, nil
}

// Current is the value in force, re-read first if a file looks changed or a
// minute has passed. The look and the read happen outside the lock, one at
// a time: a caller that comes while one is under way takes the value in
// force, so a slow file never holds up a handshake or a call behind it.
func (w *Watched[T]) Current() T {
	w.mu.Lock()
	now := w.o.Now()
	if since := now.Sub(w.checkedAt); w.busy || (since >= 0 && since < statEvery) {
		report := w.warnExpiry(now)
		if w.busy && !w.stuckSaid && now.Sub(w.busySince) > RereadEvery {
			w.stuckSaid = true
			began := w.busySince
			report = append(report, func() {
				w.o.Logger.Error(w.o.Subject+": a look at a file has not returned; the value in force stays in use until it does",
					"setting", w.setting, "since", began)
			})
		}
		value := w.value
		w.mu.Unlock()
		report.run()
		return value
	}
	w.busy, w.busySince, w.stuckSaid, w.checkedAt = true, now, false, now
	last, lastAt := w.attempt, w.attemptAt
	w.mu.Unlock()
	// busy is cleared whatever the look does, so a reload can never stop for
	// good; a panic in it still reaches the caller.
	settled := false
	defer func() {
		if !settled {
			w.mu.Lock()
			w.busy = false
			w.mu.Unlock()
		}
	}()

	fp := stampsOf(w.paths)
	fresh := fp.equal(last) && now.Sub(lastAt) < RereadEvery && !now.Before(lastAt)
	var (
		value  T
		digest [32]byte
		err    error
	)
	if !fresh {
		value, digest, err = w.read()
	}

	w.mu.Lock()
	w.busy, settled = false, true
	var report reports
	switch {
	case fresh:
	case err != nil:
		w.attempt, w.attemptAt = fp, now
		report = append(report, func() { w.o.Observer.FileReloaded(w.setting, false) })
		if msg := err.Error(); msg != w.failure || now.Sub(w.failedAt) >= failureLogEvery || now.Before(w.failedAt) {
			w.failure, w.failedAt = msg, now
			report = append(report, func() {
				w.o.Logger.Error(w.o.Subject+": a changed file was not adopted; the last good one stays in use",
					"setting", w.setting, "error", msg)
			})
		}
	case digest == w.digest:
		w.attempt, w.attemptAt = fp, now
		if w.failure != "" { // back to what is in force: nothing to adopt
			w.failure = ""
			report = append(report, func() {
				w.o.Logger.Info(w.o.Subject+": a refused file is good again; it holds what is in force", "setting", w.setting)
			})
		}
	default:
		w.attempt, w.attemptAt = fp, now
		w.value, w.digest, w.failure = value, digest, ""
		report = append(report, func() { w.o.Observer.FileReloaded(w.setting, true) })
		report = append(report, w.adopted(now)...)
	}
	report = append(report, w.warnExpiry(now)...)
	value = w.value
	w.mu.Unlock()
	report.run()
	return value
}

// reports are what a look tells the logger and the observer, called after
// the lock is let go so a slow handler holds up no handshake.
type reports []func()

func (r reports) run() {
	for _, f := range r {
		f()
	}
}

// adopted reports a newly adopted value's end, and lets its expiry be warned
// about afresh. It is called with w.mu held.
func (w *Watched[T]) adopted(now time.Time) reports {
	var report reports
	if end := w.value.End(); !end.IsZero() {
		report = append(report, func() { w.o.Observer.CertificateLoaded(w.setting, end) })
	}
	w.warnedAt = time.Time{}
	return report
}

// warnExpiry warns, at most once a day, of a certificate within a week of
// its end or past it. It is called with w.mu held.
func (w *Watched[T]) warnExpiry(now time.Time) reports {
	end := w.value.End()
	if end.IsZero() || end.Sub(now) > expiryWarnWithin {
		return nil
	}
	if !w.warnedAt.IsZero() && now.Sub(w.warnedAt) < expiryWarnEvery && !now.Before(w.warnedAt) {
		return nil
	}
	w.warnedAt = now
	msg := w.o.Subject + ": a certificate ends within a week; replace its file"
	if !end.After(now) {
		msg = w.o.Subject + ": a certificate has ended; replace its file"
	}
	return reports{func() { w.o.Logger.Warn(msg, "setting", w.setting, "not_after", end) }}
}

// read reads every file and decodes them; digest is their bytes', each
// file's length-prefixed.
func (w *Watched[T]) read() (T, [32]byte, error) {
	var zero T
	h := sha256.New()
	contents := make([][]byte, len(w.paths))
	for i, path := range w.paths {
		data, err := readSmallFile(path)
		if err != nil {
			return zero, [32]byte{}, w.o.Refuse(w.settings[i], err.Error())
		}
		contents[i] = data
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(data)))
		h.Write(n[:])
		h.Write(data)
	}
	value, err := w.load(contents)
	if err != nil {
		return zero, [32]byte{}, err
	}
	var digest [32]byte
	h.Sum(digest[:0])
	return value, digest, nil
}

// maxFileBytes bounds a file the settings name: a CA bundle, a certificate
// chain, a key or an API key is far smaller.
const maxFileBytes = 1 << 20

// readSmallFile reads a regular file of at most maxFileBytes. A FIFO, a
// device or a directory is refused before it is opened, so a read can
// neither block nor run without bound; the opened file is checked again, so
// a file swapped for another between the two is refused too.
func readSmallFile(path string) ([]byte, error) {
	before, err := os.Stat(path)
	if err != nil {
		return nil, errors.New("cannot be read: " + pathError(err))
	}
	if !before.Mode().IsRegular() {
		return nil, errors.New("is not a regular file")
	}
	f, err := openForRead(path)
	if err != nil {
		return nil, errors.New("cannot be read: " + pathError(err))
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return nil, errors.New("cannot be read: " + pathError(err))
	}
	if !opened.Mode().IsRegular() || !os.SameFile(before, opened) {
		return nil, errors.New("changed while it was opened; it is read again at the next look")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxFileBytes+1))
	if err != nil {
		return nil, errors.New("cannot be read: " + pathError(err))
	}
	if len(data) > maxFileBytes {
		return nil, errors.New("is larger than 1 MiB")
	}
	return data, nil
}

// pathError is a read failure's words, which name the path and the cause and
// never the content.
func pathError(err error) string {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Op + " " + pe.Path + ": " + pe.Err.Error()
	}
	return err.Error()
}

// fingerprint is what a look at the files saw: each one's identity, size and
// modification time, or the failure to look.
type fingerprint []stamp

type stamp struct {
	info os.FileInfo
	err  string
}

func stampsOf(paths []string) fingerprint {
	fp := make(fingerprint, len(paths))
	for i, path := range paths {
		info, err := os.Stat(path) // through a link: a swapped target is a new file
		if err != nil {
			fp[i] = stamp{err: err.Error()}
			continue
		}
		fp[i] = stamp{info: info}
	}
	return fp
}

func (f fingerprint) equal(g fingerprint) bool {
	if len(f) != len(g) {
		return false
	}
	for i := range f {
		a, b := f[i], g[i]
		if a.err != b.err || (a.info == nil) != (b.info == nil) {
			return false
		}
		if a.info == nil {
			continue
		}
		if !os.SameFile(a.info, b.info) || a.info.Size() != b.info.Size() || !a.info.ModTime().Equal(b.info.ModTime()) {
			return false
		}
	}
	return true
}

// Roots are a CA file's certificates.
type Roots struct {
	Pool     *x509.CertPool
	NotAfter time.Time
}

// End is the earliest end of the roots' certificates.
func (r Roots) End() time.Time { return r.NotAfter }

// LoadRoots decodes a CA file; setting names it in a refusal.
func LoadRoots(refuse func(setting, reason string) error, setting string) func([][]byte) (Roots, error) {
	return func(contents [][]byte) (Roots, error) {
		certs, err := ParseCertificates(contents[0])
		if err != nil {
			return Roots{}, refuse(setting, err.Error())
		}
		pool := x509.NewCertPool()
		for _, c := range certs {
			pool.AddCert(c)
		}
		return Roots{Pool: pool, NotAfter: EarliestEnd(certs)}, nil
	}
}

// Pair is a certificate chain and its key.
type Pair struct {
	Cert     tls.Certificate
	NotAfter time.Time
}

// End is the leaf certificate's end.
func (p Pair) End() time.Time { return p.NotAfter }

// LoadPair decodes a certificate file and its key file; certSetting and
// keySetting name them in a refusal.
func LoadPair(refuse func(setting, reason string) error, certSetting, keySetting string) func([][]byte) (Pair, error) {
	return func(contents [][]byte) (Pair, error) {
		certs, err := ParseCertificates(contents[0])
		if err != nil {
			return Pair{}, refuse(certSetting, err.Error())
		}
		cert, err := tls.X509KeyPair(contents[0], contents[1])
		if err != nil {
			// The standard library's words name the cause (no key found, a
			// mismatch, an unsupported type) and never hold key material.
			return Pair{}, refuse(keySetting, "is not the private key of "+certSetting+"'s certificate, or does not parse: "+err.Error())
		}
		return Pair{Cert: cert, NotAfter: certs[0].NotAfter}, nil
	}
}

// ParseCertificates decodes every PEM block of data, which must all be
// certificates that parse, and at least one. Text between blocks is ignored,
// as the standard library ignores it.
func ParseCertificates(data []byte) ([]*x509.Certificate, error) {
	var certs []*x509.Certificate
	for n := 1; ; n++ {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("PEM block %d is not a certificate", n)
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("PEM block %d is not a certificate that parses", n)
		}
		certs = append(certs, c)
	}
	if len(certs) == 0 {
		return nil, errors.New("holds no PEM certificate")
	}
	if bytes.Contains(data, []byte("-----BEGIN")) {
		// A block pem.Decode could not finish: a file cut short, or read
		// while it was written.
		return nil, fmt.Errorf("PEM block %d is not a certificate that parses", len(certs)+1)
	}
	return certs, nil
}

// EarliestEnd is the earliest end among certs.
func EarliestEnd(certs []*x509.Certificate) time.Time {
	var end time.Time
	for _, c := range certs {
		if end.IsZero() || c.NotAfter.Before(end) {
			end = c.NotAfter
		}
	}
	return end
}
