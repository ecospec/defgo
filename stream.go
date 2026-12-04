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
	"net/http"
	"reflect"
	"strings"
	"sync"

	"github.com/ecospec/defgo/balancer"
	"github.com/ecospec/defgo/internal/wire"
)

type outKind uint8

const (
	outStructEmpty outKind = iota
	outBytes
	outString
	outStream
	outJSON
)

type cleanupClosers = wire.CleanupClosers

var (
	emptyJSONReader io.Reader = bytes.NewReader(nil)
	jsonSmallPool             = sync.Pool{New: func() any { return new([4096]byte) }}
	jsonDecPool               = sync.Pool{New: func() any { return jsontext.NewDecoder(emptyJSONReader) }}
)

func closeBodyErr(rc io.ReadCloser) error {
	if rc == nil || rc == http.NoBody {
		return nil
	}
	return rc.Close()
}

func prepareBody(body any, jsonOpts jsonv2.Options, cleanup *cleanupClosers) (wire.PreparedBody, error) {
	return wire.PrepareBody(body, jsonOpts, cleanup, ErrStreamNotSeekable)
}

type trackedResponseBody struct {
	io.ReadCloser
	af        *attemptFinalizer
	status    int
	parentCtx context.Context
}

func (b *trackedResponseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		if errors.Is(err, io.EOF) {
			b.af.finishPick(b.status, true, wire.ClassifyHTTPStatus(b.status), nil)
		} else {
			finalizeStreamPick(b.af, b.status, b.parentCtx, err)
		}
	}
	return n, err
}

func (b *trackedResponseBody) Close() error {
	err := b.ReadCloser.Close()
	finalizeStreamRead(b.af, b.status, b.parentCtx, err)
	return err
}

func isNonAttemptStreamErr(parentCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	_, isPanic := errors.AsType[wire.ProgressPanicError](err)
	return isPanic || parentCtx.Err() != nil
}

func finalizeStreamPick(af *attemptFinalizer, status int, parentCtx context.Context, readErr error) {
	if isNonAttemptStreamErr(parentCtx, readErr) {
		af.finishPick(status, false, balancer.PickFaultOK, readErr)
		return
	}
	af.finishPick(status, true, balancer.PickFaultUnreachable, readErr)
}

func finalizeStreamRead(af *attemptFinalizer, status int, parentCtx context.Context, closeErr error) {
	if isNonAttemptStreamErr(parentCtx, closeErr) {
		af.finalize(status, false, balancer.PickFaultOK, closeErr)
		return
	}
	af.finalize(status, true, wire.ClassifyHTTPStatus(status), closeErr)
}

func finalizeAfterRead(af *attemptFinalizer, status int, parentCtx context.Context, err error) {
	if err == nil {
		af.finalize(status, true, wire.ClassifyHTTPStatus(status), nil)
		return
	}
	if _, isPanic := errors.AsType[wire.ProgressPanicError](err); isPanic || parentCtx.Err() != nil {
		af.finalize(status, false, balancer.PickFaultOK, err)
		return
	}
	af.finalize(status, true, balancer.PickFaultUnreachable, err)
}

func readResponseBytes(body io.ReadCloser, length, limit int64, progress func(int64, int64)) ([]byte, error) {
	defer func() { _ = closeBodyErr(body) }()
	return wire.ReadBoundedBytes(body, length, limit, progress, ErrBodyTooLarge)
}

func isJSONMediaType(ct string) bool {
	if ct == "application/json" || ct == "application/json; charset=utf-8" {
		return true
	}
	mt, _, err := mime.ParseMediaType(ct)
	return err == nil && (mt == "application/json" || (strings.HasSuffix(mt, "+json") && len(mt) > 5))
}

func (c *Client) decodeResponse(body io.ReadCloser, length int64, contentType string, progress func(int64, int64), dst any) error {
	kind := outJSON
	switch dst.(type) {
	case *struct{}:
		kind = outStructEmpty
	case *[]byte:
		kind = outBytes
	case *string:
		kind = outString
	}
	return c.decodeResponseWith(body, length, contentType, progress, dst, kind, true)
}

func (c *Client) decodeResponseWith(body io.ReadCloser, length int64, contentType string, progress func(int64, int64), dst any, kind outKind, canValidate bool) error {
	if body == nil {
		body = http.NoBody
	}
	limit := c.effectiveMaxResponseBytes()
	switch kind {
	case outStructEmpty:
		if body == http.NoBody {
			return nil
		}
		_, err := readResponseBytes(body, length, limit, progress)
		return err
	case outBytes, outString:
		b, err := readResponseBytes(body, length, limit, progress)
		if err != nil {
			return err
		}
		if kind == outBytes {
			*dst.(*[]byte) = b
		} else {
			*dst.(*string) = string(b)
		}
		return nil
	}
	if !isJSONMediaType(contentType) {
		_ = wire.DrainAndClose(body, c.effectiveMaxDrainBytes())
		return fmt.Errorf("%w: %q", ErrInvalidMediaType, contentType)
	}
	err := c.decodeJSONBody(body, length, limit, progress, dst)
	_ = closeBodyErr(body)
	if err != nil || !canValidate {
		return err
	}
	if err := wire.ValidateValue(dst); err != nil {
		return err
	}
	if rv := reflect.ValueOf(dst).Elem(); rv.Kind() == reflect.Pointer {
		return wire.ValidateValue(rv.Interface())
	}
	return nil
}

func (c *Client) decodeJSONBody(body io.ReadCloser, length, maxBytes int64, progress func(int64, int64), dst any) error {
	if progress == nil && (maxBytes <= 0 || maxBytes >= 4096) {
		small, n := jsonSmallPool.Get().(*[4096]byte), 0
		var err error
		for n < len(small) {
			var k int
			k, err = body.Read(small[n:])
			n += k
			if err != nil {
				break
			}
			if k == 0 {
				err = io.ErrNoProgress
				break
			}
		}
		if errors.Is(err, io.EOF) {
			if length > 0 && int64(n) < length {
				jsonSmallPool.Put(small)
				return io.ErrUnexpectedEOF
			}
			err = jsonv2.Unmarshal(small[:n], dst, c.jsonOpts)
			jsonSmallPool.Put(small)
			if err != nil {
				return fmt.Errorf("defgo: decode response JSON: %w", err)
			}
			return nil
		}
		if err != nil {
			jsonSmallPool.Put(small)
			return err
		}
		defer jsonSmallPool.Put(small)
		body = io.NopCloser(io.MultiReader(bytes.NewReader(small[:n]), body))
	}
	if progress != nil {
		body = &wire.ProgressReader{ReadCloser: body, Fn: progress, Total: length}
	}
	limited := wire.NewByteCountReader(body, maxBytes)
	dec := jsonDecPool.Get().(*jsontext.Decoder)
	defer func() {
		dec.Reset(emptyJSONReader)
		jsonDecPool.Put(dec)
	}()
	dec.Reset(limited, c.jsonOpts)
	err := jsonv2.UnmarshalDecode(dec, dst)
	if err == nil {
		if _, tokErr := dec.ReadToken(); tokErr != io.EOF {
			if tokErr != nil {
				err = tokErr
			} else {
				err = &jsontext.SyntacticError{ByteOffset: dec.InputOffset(), Err: errors.New("after top-level value")}
			}
		}
	}
	if err == nil && limited.Err != nil {
		err = limited.Err
	}
	if err != nil {
		if wErr := wire.WrapBodyReadError(err, limited, length, ErrBodyTooLarge); wErr != err {
			return wErr
		}
		return fmt.Errorf("defgo: decode response JSON: %w", err)
	}
	return nil
}
