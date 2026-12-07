package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"
	ttsspeak "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/tts_speak"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"

	"github.com/skrashevich/quasar-bridge/internal/wire"
)

// Synthesizer turns answer text into an Ogg Opus stream. The speaker plays it
// exactly like UniProxy speech, so only the voice changes.
type Synthesizer interface {
	Synthesize(ctx context.Context, text string) (io.ReadCloser, error)
}

const (
	maxExternalSpeechBytes = 16 << 20
	externalSpeechFrame    = 16 << 10
)

// Local speech streams use even IDs far above UniProxy's small counters; the
// speaker's own microphone streams are odd.
var externalSpeechStreams atomic.Uint32

func nextExternalSpeechStream() uint32 {
	return 1<<20 + 2*(externalSpeechStreams.Add(1)%(1<<18))
}

// errSpeechStarted marks failures after audio reached the speaker: falling back
// to UniProxy then would play the answer twice.
var errSpeechStarted = errors.New("external speech failed after playback started")

func (n *Native) externalSpeechRoute(route string) bool {
	return n.Speech != nil && slices.Contains(n.SpeechRoutes, route)
}

// speakExternal injects TtsSpeak, Opus pages and StreamControl.Close as if
// UniProxy had answered p.ttsID, so the existing playback, listening and
// cancellation paths handle them unchanged.
func (n *Native) speakExternal(p *nativeRequest, text string) error {
	started := time.Now()
	body, err := n.Speech.Synthesize(p.ctx, text)
	if err != nil {
		return err
	}
	defer body.Close()
	pages := oggPageReader{r: io.LimitReader(body, maxExternalSpeechBytes)}
	first, err := pages.next()
	if err != nil {
		return fmt.Errorf("external speech: %w", err)
	}
	streamID := nextExternalSpeechStream()
	speak := &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: newID(), RefMessageId: p.ttsID, StreamId: new(int64(streamID))}, Event: &server.TServerMessage_TEvent_TtsSpeak{TtsSpeak: &ttsspeak.TTtsSpeak{Format: "audio/opus"}}}}}
	if err := n.injectServer(p.ctx, speak); err != nil {
		return errors.Join(errSpeechStarted, err)
	}
	slog.Info("external_tts_started", "request", requestTag(p.id), "stream", streamID, "first_audio_ms", time.Since(started).Milliseconds())
	reason := stream.TStreamControl_TActionClose_OK
	sent, eos := 0, false
	chunk := first
	for {
		eos = eos || oggEOS(chunk)
		more, err := pages.next()
		if err == nil && len(chunk)+len(more) <= externalSpeechFrame {
			chunk = append(chunk, more...)
			continue
		}
		frame := append(binary.BigEndian.AppendUint32(nil, streamID), chunk...)
		if sendErr := n.Server(p.ctx, websocket.MessageBinary, frame); sendErr != nil {
			return errors.Join(errSpeechStarted, sendErr)
		}
		sent += len(chunk)
		if err == io.EOF {
			break
		}
		if err != nil {
			slog.Warn("external_tts_interrupted", "request", requestTag(p.id), "bytes", sent, "error", err.Error())
			reason = stream.TStreamControl_TActionClose_INTERNAL_ERROR
			break
		}
		chunk = more
	}
	if reason == stream.TStreamControl_TActionClose_OK && !eos {
		slog.Warn("external_tts_truncated", "request", requestTag(p.id), "bytes", sent)
		reason = stream.TStreamControl_TActionClose_INTERNAL_ERROR
	}
	end := &server.TServerMessage{Message: &server.TServerMessage_StreamControl{StreamControl: &stream.TStreamControl{MessageId: p.ttsID, StreamId: int64(streamID), Action: &stream.TStreamControl_Close{Close: &stream.TStreamControl_TActionClose{Reason: reason}}}}}
	if err := n.injectServer(p.ctx, end); err != nil {
		return errors.Join(errSpeechStarted, err)
	}
	slog.Info("external_tts_done", "request", requestTag(p.id), "stream", streamID, "bytes", sent, "complete", reason == stream.TStreamControl_TActionClose_OK, "ms", time.Since(started).Milliseconds())
	if reason != stream.TStreamControl_TActionClose_OK {
		return errSpeechStarted
	}
	return nil
}

func (n *Native) injectServer(ctx context.Context, m *server.TServerMessage) error {
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.Server(ctx, websocket.MessageBinary, b)
}

// oggPageReader returns whole, checksum-verified Ogg pages, so every frame sent
// to the speaker ends on a page boundary.
type oggPageReader struct {
	r   io.Reader
	buf []byte
	eof bool
}

func (o *oggPageReader) next() ([]byte, error) {
	for {
		if len(o.buf) >= 27 {
			if string(o.buf[:4]) != "OggS" || o.buf[4] != 0 {
				return nil, errors.New("invalid Ogg page")
			}
			count := int(o.buf[26])
			if len(o.buf) >= 27+count {
				size := 27 + count
				for _, v := range o.buf[27 : 27+count] {
					size += int(v)
				}
				if len(o.buf) >= size {
					page := bytes.Clone(o.buf[:size])
					if oggChecksum(page) != binary.LittleEndian.Uint32(page[22:26]) {
						return nil, errors.New("invalid Ogg checksum")
					}
					o.buf = o.buf[size:]
					return page, nil
				}
			}
		}
		if o.eof {
			if len(o.buf) > 0 {
				return nil, errors.New("truncated Ogg page")
			}
			return nil, io.EOF
		}
		block := make([]byte, 32<<10)
		k, err := o.r.Read(block)
		o.buf = append(o.buf, block[:k]...)
		if err == io.EOF {
			o.eof = true
		} else if err != nil {
			return nil, err
		}
	}
}

// oggEOS reports whether the last page in b carries the end-of-stream flag.
func oggEOS(b []byte) bool {
	last := -1
	for i := 0; i+27 <= len(b); {
		if string(b[i:i+4]) != "OggS" {
			return false
		}
		size := 27 + int(b[i+26])
		if i+size > len(b) {
			return false
		}
		for _, v := range b[i+27 : i+size] {
			size += int(v)
		}
		last = i
		i += size
	}
	return last >= 0 && b[last+5]&4 != 0
}

// SpeechClient calls an OpenAI-compatible POST /v1/audio/speech and expects
// Ogg Opus (response_format "opus").
type SpeechClient struct {
	BaseURL string
	APIKey  string
	Model   string
	Voice   string
	// Timeout bounds the wait for response headers; the body streams under the
	// request context.
	Timeout time.Duration
	HTTP    *http.Client
}

func (c *SpeechClient) Synthesize(ctx context.Context, text string) (io.ReadCloser, error) {
	payload := map[string]any{"model": c.Model, "input": text, "response_format": "opus"}
	if c.Voice != "" {
		payload["voice"] = c.Voice
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/audio/speech", bytes.NewReader(raw))
	if err != nil {
		cancel()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "audio/ogg")
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	timer := time.AfterFunc(timeout, cancel)
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if !timer.Stop() {
		if err == nil {
			resp.Body.Close()
		}
		cancel()
		return nil, errors.New("external speech: no response in time")
	}
	if err != nil {
		cancel()
		return nil, fmt.Errorf("external speech: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("external speech: HTTP %d", resp.StatusCode)
	}
	return cancelOnClose{resp.Body, cancel}, nil
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
