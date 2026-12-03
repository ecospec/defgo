package defgo

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

func closeBodyErr(rc io.ReadCloser) error {
	if rc == nil || rc == http.NoBody {
		return nil
	}
	return rc.Close()
}

type progressReader struct {
	io.ReadCloser
	fn    func(int64, int64)
	total int64
	read  int64
}

type progressPanicError struct {
	err error
}

func (e progressPanicError) Error() string { return e.err.Error() }
func (e progressPanicError) Unwrap() error { return e.err }

func (r *progressReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.read += int64(n)
		if panicErr := r.notify(); panicErr != nil {
			return n, panicErr
		}
	}
	return n, err
}

func (r *progressReader) notify() (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = progressPanicError{err: fmt.Errorf("defgo: progress observer panic: %v", p)}
		}
	}()
	r.fn(r.read, r.total)
	return nil
}

type errTrackingReader struct {
	io.ReadCloser
	n   int64
	err error
	eof bool
}

func (r *errTrackingReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.n += int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			r.eof = true
		} else if r.err == nil {
			r.err = err
		}
	}
	return n, err
}

type cleanupClosers struct {
	mu      sync.Mutex
	closers []io.Closer
}

func (c *cleanupClosers) add(cl io.Closer) {
	c.mu.Lock()
	c.closers = append(c.closers, cl)
	c.mu.Unlock()
}

func (c *cleanupClosers) closeAll() {
	c.mu.Lock()
	list := slices.Clone(c.closers)
	c.closers = nil
	c.mu.Unlock()
	for _, cl := range list {
		_ = cl.Close()
	}
}

type onceCloseTracker struct {
	mu     sync.Mutex
	rc     io.ReadCloser
	closed bool
}

func (t *onceCloseTracker) Read(p []byte) (int, error) {
	return t.rc.Read(p)
}

func (t *onceCloseTracker) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()
	return t.rc.Close()
}

type preparedBody struct {
	contentType   string
	contentLength int64
	first         io.ReadCloser
	getBody       func() (io.ReadCloser, error)
}

func buildMultipartBytes(v MultipartBody) ([]byte, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	if err := v.Build(w); err != nil {
		return nil, "", fmt.Errorf("defgo: multipart build failed: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, "", fmt.Errorf("defgo: multipart close failed: %w", err)
	}
	return buf.Bytes(), w.FormDataContentType(), nil
}

func prepareBody(body any, jsonOpts jsonv2.Options, cleanup *cleanupClosers) (preparedBody, error) {
	switch v := body.(type) {
	case nil:
		return preparedBody{}, nil
	case string:
		data := []byte(v)
		return preparedBody{
			contentType:   "text/plain; charset=utf-8",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	case []byte:
		data := bytes.Clone(v)
		return preparedBody{
			contentType:   "application/octet-stream",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	case url.Values:
		data := []byte(v.Encode())
		return preparedBody{
			contentType:   "application/x-www-form-urlencoded",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	case MultipartBody:
		if v.Build == nil {
			return preparedBody{}, errors.New("defgo: multipart builder cannot be nil")
		}
		data, ct, err := buildMultipartBytes(v)
		if err != nil {
			return preparedBody{}, err
		}
		return preparedBody{
			contentType:   ct,
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody: func() (io.ReadCloser, error) {
				b, _, err := buildMultipartBytes(v)
				if err != nil {
					return nil, err
				}
				return io.NopCloser(bytes.NewReader(b)), nil
			},
		}, nil
	case StreamBody:
		return prepareStreamBody(v, cleanup)
	case jsontext.Value:
		data := bytes.Clone([]byte(v))
		return preparedBody{
			contentType:   "application/json",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	default:
		data, err := jsonv2.Marshal(body, jsonOpts)
		if err != nil {
			return preparedBody{}, fmt.Errorf("defgo: marshal request JSON: %w", err)
		}
		return preparedBody{
			contentType:   "application/json",
			contentLength: int64(len(data)),
			first:         io.NopCloser(bytes.NewReader(data)),
			getBody:       func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		}, nil
	}
}

func prepareStreamBody(v StreamBody, cleanup *cleanupClosers) (preparedBody, error) {
	if v.Reader == nil && v.Rewind == nil {
		return preparedBody{}, errors.New("defgo: StreamBody requires Reader or Rewind")
	}
	if v.Rewind != nil {
		var first io.ReadCloser
		if v.Reader != nil {
			tracked := &onceCloseTracker{rc: v.Reader}
			cleanup.add(tracked)
			first = tracked
		} else {
			r, err := v.Rewind()
			if r != nil {
				tracked := &onceCloseTracker{rc: r}
				cleanup.add(tracked)
				first = tracked
			}
			if err != nil {
				return preparedBody{}, fmt.Errorf("defgo: StreamBody.Rewind failed: %w", err)
			}
			if first == nil {
				return preparedBody{}, errors.New("defgo: StreamBody.Rewind returned nil reader")
			}
		}
		rewind := v.Rewind
		return preparedBody{
			contentType:   v.ContentType,
			contentLength: v.ContentLength,
			first:         first,
			getBody: func() (io.ReadCloser, error) {
				r, err := rewind()
				if r != nil {
					tracked := &onceCloseTracker{rc: r}
					cleanup.add(tracked)
					r = tracked
				}
				if err != nil {
					return nil, fmt.Errorf("defgo: StreamBody.Rewind failed: %w", err)
				}
				if r == nil {
					return nil, errors.New("defgo: StreamBody.Rewind returned nil reader")
				}
				return r, nil
			},
		}, nil
	}
	underlying := &onceCloseTracker{rc: v.Reader}
	cleanup.add(underlying)
	if seeker, ok := v.Reader.(io.Seeker); ok {
		offset, err := seeker.Seek(0, io.SeekCurrent)
		if err == nil {
			return preparedBody{
				contentType:   v.ContentType,
				contentLength: v.ContentLength,
				first:         io.NopCloser(v.Reader),
				getBody: func() (io.ReadCloser, error) {
					if _, err := seeker.Seek(offset, io.SeekStart); err != nil {
						return nil, fmt.Errorf("%w: %w", ErrStreamNotSeekable, err)
					}
					return io.NopCloser(v.Reader), nil
				},
			}, nil
		}
	}
	return preparedBody{
		contentType:   v.ContentType,
		contentLength: v.ContentLength,
		first:         underlying,
		getBody:       nil,
	}, nil
}

type trackedResponseBody struct {
	io.ReadCloser
	finalize func(error)
}

func (b *trackedResponseBody) Close() error {
	err := b.ReadCloser.Close()
	b.finalize(err)
	return err
}

func finalizeStreamRead(af *attemptFinalizer, status int, parentCtx context.Context, closeErr error) {
	if closeErr != nil && parentCtx.Err() != nil {
		af.finalize(status, false, balancer.PickFaultOK, closeErr)
		return
	}
	af.finalize(status, true, wire.ClassifyHTTPStatus(status), closeErr)
}

func finalizeAfterRead(af *attemptFinalizer, status int, parentCtx context.Context, err error) {
	if af == nil {
		return
	}
	if _, isPanic := errors.AsType[progressPanicError](err); isPanic {
		af.finalize(status, false, balancer.PickFaultOK, err)
		return
	}
	if parentCtx.Err() != nil {
		af.finalize(status, false, balancer.PickFaultOK, err)
		return
	}
	af.finalize(status, true, balancer.PickFaultUnreachable, err)
}

func wrapBodyReadError(err error, tracked *errTrackingReader, length int64) error {
	if errors.Is(err, wire.ErrBufferExceeded) {
		return fmt.Errorf("%w: %w", ErrBodyTooLarge, err)
	}
	if _, isPanic := errors.AsType[progressPanicError](err); isPanic {
		return err
	}
	if _, isPanic := errors.AsType[progressPanicError](tracked.err); isPanic {
		return tracked.err
	}
	if tracked.err != nil {
		return tracked.err
	}
	if (tracked.eof || errors.Is(err, io.EOF)) && length > 0 && tracked.n < length {
		return io.ErrUnexpectedEOF
	}
	return err
}

func readResponseBytes(body io.ReadCloser, length, limit int64, progress func(int64, int64)) ([]byte, error) {
	defer body.Close()
	if progress != nil {
		body = &progressReader{ReadCloser: body, fn: progress, total: length}
	}
	tracked := &errTrackingReader{ReadCloser: body}
	limited := wire.NewByteCountReader(tracked, limit)
	var buf bytes.Buffer
	var chunk [32 << 10]byte
	for {
		n, err := limited.Read(chunk[:])
		buf.Write(chunk[:n])
		if err != nil {
			if errors.Is(err, io.EOF) && (length <= 0 || tracked.n >= length) {
				return buf.Bytes(), nil
			}
			return nil, wrapBodyReadError(err, tracked, length)
		}
		if n == 0 {
			return nil, io.ErrNoProgress
		}
	}
}

func isJSONMediaType(contentType string) bool {
	media, _, err := mime.ParseMediaType(contentType)
	return err == nil && (strings.EqualFold(media, "application/json") || strings.HasSuffix(strings.ToLower(media), "+json"))
}

func (c *Client) decodeResponse(body io.ReadCloser, length int64, contentType string, progress func(int64, int64), dst any) error {
	maxBytes := c.effectiveMaxResponseBytes()
	switch d := dst.(type) {
	case *struct{}:
		return wire.DrainAndClose(body, c.effectiveMaxDrainBytes())
	case *string:
		data, err := readResponseBytes(body, length, maxBytes, progress)
		if err != nil {
			return err
		}
		*d = string(data)
		return nil
	case *[]byte:
		data, err := readResponseBytes(body, length, maxBytes, progress)
		if err != nil {
			return err
		}
		*d = data
		return nil
	}
	if !isJSONMediaType(contentType) {
		_ = wire.DrainAndClose(body, c.effectiveMaxDrainBytes())
		return fmt.Errorf("%w: %q", ErrInvalidMediaType, contentType)
	}
	defer body.Close()
	if progress != nil {
		body = &progressReader{ReadCloser: body, fn: progress, total: length}
	}
	tracked := &errTrackingReader{ReadCloser: body}
	limited := wire.NewByteCountReader(tracked, maxBytes)
	if err := jsonv2.UnmarshalRead(limited, dst, c.jsonOpts); err != nil {
		return wrapBodyReadError(err, tracked, length)
	}
	if tracked.err != nil || (length > 0 && tracked.n < length) {
		return wrapBodyReadError(io.ErrUnexpectedEOF, tracked, length)
	}
	if err := validateValue(dst); err != nil {
		return err
	}
	rv := reflect.ValueOf(dst)
	if rv.Kind() == reflect.Pointer && !rv.IsNil() {
		if err := validateValue(rv.Elem().Interface()); err != nil {
			return err
		}
	}
	return nil
}
