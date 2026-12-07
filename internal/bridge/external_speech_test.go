package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/coder/websocket"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"

	"github.com/skrashevich/quasar-bridge/internal/wire"
)

type fakeSynth struct {
	mu    sync.Mutex
	texts []string
	audio []byte
	err   error
}

func (f *fakeSynth) Synthesize(_ context.Context, text string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.texts = append(f.texts, text)
	if f.err != nil {
		return nil, f.err
	}
	return io.NopCloser(iotest.HalfReader(bytes.NewReader(f.audio))), nil
}

func (f *fakeSynth) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.texts)
}

// externalSession keeps raw downstream bytes: Opus frames are not protobuf.
func externalSession(t *testing.T, route string, synth Synthesizer) (*Native, chan wire.Frame, chan []byte) {
	t.Helper()
	up, down := make(chan wire.Frame, 100), make(chan []byte, 100)
	n := NewNative(t.Context(), func(_ context.Context, _ websocket.MessageType, b []byte) error {
		up <- wire.Decode(b, wire.ClientToServer)
		return nil
	}, func(_ context.Context, _ websocket.MessageType, b []byte) error {
		down <- bytes.Clone(b)
		return nil
	}, resolverFunc(func(context.Context, string) (Resolution, error) {
		return Resolution{Route: route, Answer: "Свет на кухне выключен."}, nil
	}))
	n.Speech, n.SpeechRoutes = synth, []string{"llm"}
	t.Cleanup(n.Close)
	return n, up, down
}

func nextRaw(t *testing.T, frames <-chan []byte) []byte {
	t.Helper()
	select {
	case b := <-frames:
		return b
	case <-time.After(2 * time.Second):
		t.Fatal("missing downstream frame")
		return nil
	}
}

type externalPlayback struct {
	speakRef    string
	stream      uint32
	audio       []byte
	closeReason stream.TStreamControl_TActionClose_EReason
	closeID     string
}

// playExternal sends one text request and reads until the speech stream closes.
func playExternal(t *testing.T, n *Native, down <-chan []byte, id string) externalPlayback {
	t.Helper()
	if err := n.Client(t.Context(), websocket.MessageBinary, soundInput(id)); err != nil {
		t.Fatal(err)
	}
	var got externalPlayback
	for {
		b := nextRaw(t, down)
		if got.stream != 0 && len(b) >= 4 && binary.BigEndian.Uint32(b) == got.stream {
			got.audio = append(got.audio, b[4:]...)
			continue
		}
		f := wire.Decode(b, wire.ServerToClient)
		if e := f.Server.GetEvent(); e.GetTtsSpeak() != nil {
			got.speakRef, got.stream = e.GetHeader().GetRefMessageId(), uint32(e.GetHeader().GetStreamId())
			if e.GetTtsSpeak().GetFormat() != "audio/opus" {
				t.Fatalf("format=%q", e.GetTtsSpeak().GetFormat())
			}
		}
		if sc := f.Server.GetStreamControl(); sc.GetClose() != nil && got.stream != 0 && uint32(sc.GetStreamId()) == got.stream {
			got.closeReason, got.closeID = sc.GetClose().GetReason(), sc.GetMessageId()
			return got
		}
	}
}

func upstreamTTS(up <-chan wire.Frame) []string {
	var texts []string
	for {
		select {
		case f := <-up:
			if g := f.Client.GetEvent().GetTtsGenerate(); g != nil {
				texts = append(texts, g.GetText())
			}
		default:
			return texts
		}
	}
}

func TestExternalSpeechReplacesYandexTTS(t *testing.T) {
	audio := append(speechFixture(9), speechPacketFixture(10, []byte{0xf8, 1, 2})...)
	synth := &fakeSynth{audio: audio}
	n, up, down := externalSession(t, "llm", synth)
	got := playExternal(t, n, down, "external")
	if got.speakRef != "external" || got.closeID != "external" {
		t.Fatalf("speech not correlated with the request: speak=%q close=%q", got.speakRef, got.closeID)
	}
	if got.stream < 1<<20 || got.stream%2 != 0 {
		t.Fatalf("stream=%d, want a high even local stream", got.stream)
	}
	if !bytes.Equal(got.audio, audio) || got.closeReason != stream.TStreamControl_TActionClose_OK {
		t.Fatalf("audio %d/%d bytes, close %v", len(got.audio), len(audio), got.closeReason)
	}
	if calls := synth.calls(); !slices.Equal(calls, []string{"Свет на кухне выключен."}) {
		t.Fatalf("synthesized %q", calls)
	}
	if texts := upstreamTTS(up); len(texts) != 0 {
		t.Fatalf("Yandex TTS was also asked: %q", texts)
	}
}

func TestExternalSpeechFallsBackBeforeAudio(t *testing.T) {
	for name, synth := range map[string]*fakeSynth{
		"error":   {err: errors.New("HTTP 502")},
		"not ogg": {audio: []byte("<html>bad gateway</html>")},
		"empty":   {},
	} {
		t.Run(name, func(t *testing.T) {
			n, up, _ := externalSession(t, "llm", synth)
			if err := n.Client(t.Context(), websocket.MessageBinary, soundInput("fallback")); err != nil {
				t.Fatal(err)
			}
			deadline := time.After(2 * time.Second)
			for {
				select {
				case f := <-up:
					if g := f.Client.GetEvent().GetTtsGenerate(); g != nil {
						if g.GetText() != "Свет на кухне выключен." {
							t.Fatalf("fallback text %q", g.GetText())
						}
						return
					}
				case <-deadline:
					t.Fatal("no Yandex TTS fallback")
				}
			}
		})
	}
}

func TestExternalSpeechKeepsYandexVoiceForOtherRoutes(t *testing.T) {
	synth := &fakeSynth{audio: speechFixture(3)}
	n, up, _ := externalSession(t, "diagnostics", synth)
	if err := n.Client(t.Context(), websocket.MessageBinary, soundInput("other")); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(2 * time.Second)
	for {
		select {
		case f := <-up:
			if f.Client.GetEvent().GetTtsGenerate() != nil {
				if calls := synth.calls(); len(calls) != 0 {
					t.Fatalf("external speech used for another route: %q", calls)
				}
				return
			}
		case <-deadline:
			t.Fatal("no Yandex TTS")
		}
	}
}

func TestExternalSpeechTruncatedStreamClosesWithError(t *testing.T) {
	full := speechFixture(5)
	cut := full[:len(full)-1]
	pages := oggPageReader{r: bytes.NewReader(full)}
	var withoutEOS []byte
	for range 2 { // OpusHead and OpusTags only
		p, err := pages.next()
		if err != nil {
			t.Fatal(err)
		}
		withoutEOS = append(withoutEOS, p...)
	}
	for name, audio := range map[string][]byte{"no EOS": withoutEOS, "partial page": cut} {
		t.Run(name, func(t *testing.T) {
			n, up, down := externalSession(t, "llm", &fakeSynth{audio: audio})
			got := playExternal(t, n, down, "truncated")
			if got.closeReason != stream.TStreamControl_TActionClose_INTERNAL_ERROR {
				t.Fatalf("close reason %v", got.closeReason)
			}
			if texts := upstreamTTS(up); len(texts) != 0 {
				t.Fatalf("answer would be spoken twice: %q", texts)
			}
		})
	}
}

func TestOggPageReader(t *testing.T) {
	audio := append(speechFixture(1), speechFixture(2)...)
	r := oggPageReader{r: iotest.OneByteReader(bytes.NewReader(audio))}
	var joined []byte
	pages := 0
	for {
		p, err := r.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if oggEOS(p) != (pages%3 == 2) {
			t.Fatalf("page %d EOS=%v", pages, oggEOS(p))
		}
		pages++
		joined = append(joined, p...)
	}
	if pages != 6 || !bytes.Equal(joined, audio) {
		t.Fatalf("pages=%d", pages)
	}
	broken := bytes.Clone(audio)
	broken[30] ^= 1
	if _, err := (&oggPageReader{r: bytes.NewReader(broken)}).next(); err == nil {
		t.Fatal("checksum error not detected")
	}
	if _, err := (&oggPageReader{r: bytes.NewReader(audio[:20])}).next(); err == nil || err == io.EOF {
		t.Fatalf("truncated page: %v", err)
	}
}

func TestSpeechClient(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/audio/speech" || r.Header.Get("Authorization") != "Bearer key" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		if err := json.UnmarshalRead(r.Body, &got); err != nil {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		if got["input"] == "медленно" {
			time.Sleep(300 * time.Millisecond)
		}
		w.Header().Set("Content-Type", "audio/ogg")
		_, _ = w.Write([]byte("OggS-audio"))
	}))
	defer srv.Close()
	c := &SpeechClient{BaseURL: srv.URL + "/v1/", APIKey: "key", Model: "silero", Voice: "kseniya", Timeout: time.Second}
	body, err := c.Synthesize(t.Context(), "Привет")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(body)
	body.Close()
	if string(data) != "OggS-audio" || got["model"] != "silero" || got["voice"] != "kseniya" || got["response_format"] != "opus" || got["input"] != "Привет" {
		t.Fatalf("data=%q request=%v", data, got)
	}
	if _, err := (&SpeechClient{BaseURL: srv.URL + "/v1", APIKey: "wrong"}).Synthesize(t.Context(), "x"); err == nil {
		t.Fatal("HTTP error not reported")
	}
	c.Timeout = 50 * time.Millisecond
	if _, err := c.Synthesize(t.Context(), "медленно"); err == nil {
		t.Fatal("header timeout not enforced")
	}
}
