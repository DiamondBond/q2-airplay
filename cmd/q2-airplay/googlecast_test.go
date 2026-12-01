package main

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCastMessage(t *testing.T) {
	m := castMsg{"sender-0", "receiver-0", nsHeartbeat, `{"type":"PING"}`}
	b := m.encode()
	if int(binary.BigEndian.Uint32(b)) != len(b)-4 {
		t.Fatal("the frame's length")
	}
	if got, err := decodeCast(b[4:]); err != nil || got != m {
		t.Fatalf("%+v %v", got, err)
	}
	// A frame laid out by hand from cast_channel.proto's CastMessage: protocol_version (1, varint),
	// source_id (2), destination_id (3), namespace (4), payload_type (5, varint), payload_utf8 (6),
	// then fields this app skips: payload_binary (7, bytes), continued (8, varint).
	str := func(field byte, s string) []byte { return append([]byte{field<<3 | 2, byte(len(s))}, s...) }
	var f []byte
	f = append(f, 1<<3, 0)
	f = append(f, str(2, "web-5")...)
	f = append(f, str(3, "sender-0")...)
	f = append(f, str(4, nsMedia)...)
	f = append(f, 5<<3, 0)
	f = append(f, str(6, `{"type":"MEDIA_STATUS"}`)...)
	f = append(f, str(7, "\x00\x01")...)
	f = append(f, 8<<3, 1)
	got, err := decodeCast(f)
	if err != nil || got != (castMsg{"web-5", "sender-0", nsMedia, `{"type":"MEDIA_STATUS"}`}) {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := decodeCast(f[:len(f)-5]); err == nil {
		t.Fatal("a cut message read")
	}
}

func TestCastBrowser(t *testing.T) {
	b := &browser{services: map[string]*service{}, hosts: map[string]net.IP{}, self: map[string]bool{}}
	now := time.Now()
	ip := net.IPv4(10, 0, 0, 7)
	for _, m := range [][]byte{
		response("Kitchen", airplayType, "nest.local.", 7000, []string{"model=AudioAccessory1,1"}, ip),
		response("Google-Nest-Mini-abc", castType, "nest.local.", 8009, []string{"id=abc", "fn=Kitchen", "md=Google Nest Mini"}, ip),
		response("Google-Cast-Group-def", castType, "nest.local.", 32187, []string{"id=def", "fn=Downstairs", "md=Google Cast Group"}, ip),
	} {
		rrs, err := parseMessage(m)
		if err != nil {
			t.Fatal(err)
		}
		b.take(rrs, now)
	}
	sp := b.speakers(now)
	if len(sp) != 3 {
		t.Fatalf("%+v", sp)
	}
	g, k1, k2 := sp[0], sp[1], sp[2]
	if g.Name != "Downstairs" || !g.Cast || g.Port != 32187 || g.Model != "Google Cast Group" {
		t.Fatalf("%+v", g)
	}
	if k1.Name != "Kitchen" || k1.Cast || !k1.AirPlay2 || k2.Name != "Kitchen" || !k2.Cast || k2.Port != 8009 || k2.Model != "Google Nest Mini" {
		t.Fatalf("%+v %+v", k1, k2)
	}
	if k1.key() == k2.key() || g.key() == k2.key() || k2.key() != "Kitchen@10.0.0.7:8009" {
		t.Fatalf("keys %q %q %q", k1.key(), k2.key(), g.key())
	}
}

// castFake is a Cast speaker: a TLS listener speaking CASTV2 as pychromecast expects one to, with the
// Default Media Receiver. It fetches each LOAD's stream and keeps what it got.
type castFake struct {
	t       *testing.T
	l       net.Listener
	mu      sync.Mutex
	msgs    []fakeMsg
	conns   int
	conn    net.Conn
	gate    chan struct{} // the first LOAD reports PLAYING once this closes
	fail    int           // LOADs to refuse (LOAD_FAILED) first
	media   int
	wmu     sync.Mutex // one write at a time on the connection
	level   float64    // the speaker's volume
	app     string     // the app it runs: "" none
	streams map[string]*fakeStream
}

type fakeMsg struct {
	dst, ns, typ string
	body         map[string]any
}

type fakeStream struct {
	header []byte
	frames []uint16 // each frame's left sample
	ended  bool
	status int
}

func newCastFake(t *testing.T) *castFake {
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	if err != nil {
		t.Fatal(err)
	}
	f := &castFake{t: t, l: l, gate: make(chan struct{}), streams: map[string]*fakeStream{}}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns++
			f.conn = c
			f.mu.Unlock()
			go f.serve(c)
		}
	}()
	return f
}

func (f *castFake) port() int { return f.l.Addr().(*net.TCPAddr).Port }

func (f *castFake) send(c net.Conn, src, ns string, v map[string]any) {
	b, _ := json.Marshal(v)
	f.wmu.Lock()
	c.Write(castMsg{src, "sender-0", ns, string(b)}.encode())
	f.wmu.Unlock()
}

// receiver is a RECEIVER_STATUS: the volume, and the app running (ours, CC1AD845, as web-1).
func (f *castFake) receiver(req any) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := map[string]any{"volume": map[string]any{"level": f.level, "muted": false}, "applications": []any{}}
	if f.app != "" {
		st["applications"] = []any{map[string]any{"appId": f.app, "displayName": "Default Media Receiver",
			"namespaces": []any{map[string]any{"name": nsMedia}}, "sessionId": "sess-1", "transportId": "web-1", "statusText": ""}}
	}
	return map[string]any{"type": "RECEIVER_STATUS", "requestId": req, "status": st}
}

// push sends the speaker's own news on the open connection: a RECEIVER_STATUS as it stands, or a
// MEDIA_STATUS of media session id.
func (f *castFake) pushReceiver() {
	f.mu.Lock()
	c := f.conn
	f.mu.Unlock()
	f.send(c, "receiver-0", nsReceiver, f.receiver(0))
}

func (f *castFake) pushMedia(id int, state, reason string, ct float64) {
	f.mu.Lock()
	c := f.conn
	f.mu.Unlock()
	st := map[string]any{"mediaSessionId": id, "playerState": state, "currentTime": ct}
	if reason != "" {
		st["idleReason"] = reason
	}
	f.send(c, "web-1", nsMedia, map[string]any{"type": "MEDIA_STATUS", "requestId": 0, "status": []any{st}})
}

func (f *castFake) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	f.mu.Lock()
	f.app, f.level = "", 0.5
	f.mu.Unlock()
	for {
		var n [4]byte
		if _, err := io.ReadFull(r, n[:]); err != nil {
			return
		}
		b := make([]byte, binary.BigEndian.Uint32(n[:]))
		if _, err := io.ReadFull(r, b); err != nil {
			return
		}
		m, err := decodeCast(b)
		if err != nil {
			f.t.Errorf("the fake read a bad message: %v", err)
			return
		}
		var body map[string]any
		json.Unmarshal([]byte(m.payload), &body)
		typ, _ := body["type"].(string)
		f.mu.Lock()
		f.msgs = append(f.msgs, fakeMsg{m.dst, m.ns, typ, body})
		f.mu.Unlock()
		req := body["requestId"]
		switch m.ns + " " + typ {
		case nsHeartbeat + " PING":
			f.send(c, m.dst, nsHeartbeat, map[string]any{"type": "PONG"})
		case nsReceiver + " SET_VOLUME":
			if v, ok := body["volume"].(map[string]any)["level"].(float64); ok {
				f.mu.Lock()
				f.level = v
				f.mu.Unlock()
			}
			f.send(c, "receiver-0", nsReceiver, f.receiver(req))
		case nsReceiver + " GET_STATUS":
			f.send(c, "receiver-0", nsReceiver, f.receiver(req))
		case nsReceiver + " LAUNCH":
			f.mu.Lock()
			f.app = castApp
			f.mu.Unlock()
			f.send(c, "receiver-0", nsReceiver, f.receiver(req))
		case nsReceiver + " STOP":
			f.mu.Lock()
			f.app = ""
			f.mu.Unlock()
			f.send(c, "receiver-0", nsReceiver, f.receiver(req))
		case nsMedia + " LOAD":
			f.mu.Lock()
			if f.fail > 0 {
				f.fail--
				f.mu.Unlock()
				f.send(c, "web-1", nsMedia, map[string]any{"type": "LOAD_FAILED", "requestId": req})
				continue
			}
			f.media++
			id := f.media
			f.mu.Unlock()
			url := body["media"].(map[string]any)["contentId"].(string)
			go func() {
				f.fetch(url)
				if id == 1 {
					<-f.gate
				}
				f.send(c, "web-1", nsMedia, map[string]any{"type": "MEDIA_STATUS", "requestId": req, "status": []any{
					map[string]any{"mediaSessionId": id, "playerState": "PLAYING", "currentTime": 0.5, "media": map[string]any{"contentId": url}}}})
			}()
		case nsMedia + " STOP":
			f.send(c, "web-1", nsMedia, map[string]any{"type": "MEDIA_STATUS", "requestId": req, "status": []any{
				map[string]any{"mediaSessionId": body["mediaSessionId"], "playerState": "IDLE", "idleReason": "CANCELLED"}}})
		}
	}
}

// fetch GETs a stream as a speaker does, keeping its header and first frames, and reads on until it ends.
func (f *castFake) fetch(url string) {
	s := &fakeStream{}
	f.mu.Lock()
	f.streams[url] = s
	f.mu.Unlock()
	resp, err := http.Get(url)
	if err != nil {
		f.t.Errorf("GET %s: %v", url, err)
		return
	}
	f.mu.Lock()
	s.status = resp.StatusCode
	f.mu.Unlock()
	if resp.StatusCode != 200 {
		resp.Body.Close()
		return
	}
	go func() {
		defer resp.Body.Close()
		h := make([]byte, castWAVHeader)
		if _, err := io.ReadFull(resp.Body, h); err != nil {
			return
		}
		f.mu.Lock()
		s.header = h
		f.mu.Unlock()
		buf := make([]byte, 4)
		for {
			if _, err := io.ReadFull(resp.Body, buf); err != nil {
				f.mu.Lock()
				s.ended = true
				f.mu.Unlock()
				return
			}
			f.mu.Lock()
			if len(s.frames) < 3*tapRate {
				s.frames = append(s.frames, binary.LittleEndian.Uint16(buf))
			}
			f.mu.Unlock()
		}
	}()
}

func (f *castFake) sent(ns, typ string) []fakeMsg {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fakeMsg
	for _, m := range f.msgs {
		if m.ns == ns && m.typ == typ {
			out = append(out, m)
		}
	}
	return out
}

func (f *castFake) stream(url string) fakeStream {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.streams[url]; s != nil {
		return fakeStream{append([]byte(nil), s.header...), append([]uint16(nil), s.frames...), s.ended, s.status}
	}
	return fakeStream{}
}

func loadURL(m fakeMsg) string {
	return m.body["media"].(map[string]any)["contentId"].(string)
}

// TestCastEngine plays the simulated filter on a fake Cast speaker: launched, loaded, muted only once it
// plays; the volume, a pause, a seek, a dropped connection and letting go.
func TestCastEngine(t *testing.T) {
	dir := t.TempDir()
	tp, err := openTap(filepath.Join(dir, "q2cast"))
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "track"), []byte("path=/nowhere/a.flac\ntitle=Money\nartist=Pink Floyd\nalbum=DSOTM\nlength=382\n"), 0o644)
	tp.set(offVolume, 0xffffffff)
	flt := &filter{t: tp, id: 1, stop: make(chan struct{})}
	defer close(flt.stop)
	flt.set(true)
	go flt.run()
	fake := newCastFake(t)
	e := newEngine(tp, engineOptions{track: filepath.Join(dir, "track"), levels: map[string]int{"Kitchen": 42},
		delayMS: func() int { return 1000 }})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { e.run(stop); close(done) }()
	defer func() {
		select {
		case <-stop:
		default:
			close(stop)
			<-done
		}
	}()
	sp := speaker{Name: "Kitchen", IP: "127.0.0.1", Port: fake.port(), Cast: true}
	e.choose(&sp)

	// CONNECT, then the Default Media Receiver launched, its transport connected, a LOAD.
	waitFor(t, "LOAD", 5*time.Second, func() bool { return len(fake.sent(nsMedia, "LOAD")) == 1 })
	var order []string
	fake.mu.Lock()
	for _, m := range fake.msgs {
		if m.ns != nsHeartbeat {
			order = append(order, m.dst+" "+m.typ)
		}
	}
	fake.mu.Unlock()
	if want := "receiver-0 CONNECT,receiver-0 GET_STATUS,receiver-0 LAUNCH,web-1 CONNECT,web-1 LOAD"; strings.Join(order, ",") != want {
		t.Fatalf("%v, want %s", order, want)
	}
	if a := fake.sent(nsReceiver, "LAUNCH")[0]; a.body["appId"] != "CC1AD845" {
		t.Fatalf("%v", a.body)
	}
	load := fake.sent(nsMedia, "LOAD")[0]
	media := load.body["media"].(map[string]any)
	meta := media["metadata"].(map[string]any)
	if load.body["sessionId"] != "sess-1" || load.body["autoplay"] != true || media["contentType"] != "audio/wav" ||
		media["streamType"] != "LIVE" || meta["metadataType"] != 3.0 || meta["title"] != "Money" ||
		meta["artist"] != "Pink Floyd" || meta["albumName"] != "DSOTM" || !strings.HasPrefix(loadURL(load), "http://127.0.0.1:") {
		t.Fatalf("%v", load.body)
	}
	if tp.i32(offSpk) != 50 {
		t.Fatalf("demo told %d, not the speaker's 50", tp.i32(offSpk))
	}

	// The speaker fetches the stream: a WAV header, then the tap's frames from the LOAD's on, in order.
	first := loadURL(load)
	waitFor(t, "frames", 3*time.Second, func() bool { return len(fake.stream(first).frames) > tapRate/2 })
	s := fake.stream(first)
	if string(s.header[:4]) != "RIFF" || string(s.header[8:16]) != "WAVEfmt " || string(s.header[36:40]) != "data" ||
		binary.LittleEndian.Uint32(s.header[24:]) != tapRate || binary.LittleEndian.Uint16(s.header[22:]) != 2 ||
		binary.LittleEndian.Uint16(s.header[34:]) != 16 || binary.LittleEndian.Uint32(s.header[40:]) != 0xffffffff {
		t.Fatalf("header % x", s.header)
	}
	e.mu.Lock()
	from, _ := e.c.st.state()
	e.mu.Unlock()
	for i, v := range s.frames {
		if v != uint16(from+uint32(i)) {
			t.Fatalf("frame %d is %d, not %d", i, v, uint16(from+uint32(i)))
		}
	}

	// Not muted until the speaker plays.
	time.Sleep(400 * time.Millisecond)
	if tp.u32(offMute) != 0 || tp.u32(offState) != castConnecting {
		t.Fatalf("mute %d state %d before the speaker played", tp.u32(offMute), tp.u32(offState))
	}
	close(fake.gate)
	waitFor(t, "the mute", time.Second, func() bool { return tp.u32(offMute) == 1 && tp.u32(offState) == castOn })

	// The volume follows the wheel once demo gives the speaker's: its own 50 back is no change.
	tp.set(offVolume, 50)
	time.Sleep(400 * time.Millisecond)
	if len(fake.sent(nsReceiver, "SET_VOLUME")) != 0 {
		t.Fatal("a volume sent before the Q2 turned it")
	}
	tp.set(offVolume, 61)
	waitFor(t, "SET_VOLUME", time.Second, func() bool { return len(fake.sent(nsReceiver, "SET_VOLUME")) == 1 })
	if v := fake.sent(nsReceiver, "SET_VOLUME")[0].body["volume"].(map[string]any)["level"]; v != 0.61 {
		t.Fatalf("level %v", v)
	}
	if m, ok := e.takeLevels(); !ok || m["Kitchen"] != 61 {
		t.Fatalf("%v %v", m, ok)
	}
	// Turned down on the speaker itself: the Q2 shows it and sends nothing back; demo's echo of it
	// is no change, the wheel's next step goes on from it.
	time.Sleep(1100 * time.Millisecond) // past the window an answer to our own SET_VOLUME may come in
	spk := tp.u32(offSpkSeq)
	fake.mu.Lock()
	fake.level = 0.10
	fake.mu.Unlock()
	fake.pushReceiver()
	waitFor(t, "the speaker's level", time.Second, func() bool { return tp.u32(offSpkSeq) == spk+1 && tp.i32(offSpk) == 10 })
	tp.set(offVolume, 10)
	time.Sleep(400 * time.Millisecond)
	if len(fake.sent(nsReceiver, "SET_VOLUME")) != 1 {
		t.Fatal("the speaker's own level sent back")
	}
	tp.set(offVolume, 11)
	waitFor(t, "SET_VOLUME 0.11", time.Second, func() bool { return len(fake.sent(nsReceiver, "SET_VOLUME")) == 2 })
	if v := fake.sent(nsReceiver, "SET_VOLUME")[1].body["volume"].(map[string]any)["level"]; v != 0.11 {
		t.Fatalf("level %v", v)
	}

	// A pause: the speaker's player stopped, the stream ended, the Q2 still muted. Play: a new LOAD
	// on a new path from what the speaker last played (0.3 s in, as it says, and on since); the old path
	// refused.
	fake.pushMedia(1, "PLAYING", "", 0.3)
	time.Sleep(100 * time.Millisecond)
	flt.set(false)
	waitFor(t, "STOP", 2*time.Second, func() bool { return len(fake.sent(nsMedia, "STOP")) == 1 })
	if st := fake.sent(nsMedia, "STOP")[0]; st.body["mediaSessionId"] != 1.0 {
		t.Fatalf("%v", st.body)
	}
	waitFor(t, "the stream's end", 2*time.Second, func() bool { return fake.stream(first).ended })
	if tp.u32(offMute) != 1 {
		t.Fatal("a pause unmuted the Q2")
	}
	time.Sleep(300 * time.Millisecond)
	flt.set(true)
	waitFor(t, "the resume's LOAD", 2*time.Second, func() bool { return len(fake.sent(nsMedia, "LOAD")) == 2 })
	second := loadURL(fake.sent(nsMedia, "LOAD")[1])
	if second == first {
		t.Fatal("the same path again")
	}
	waitFor(t, "frames after the pause", 3*time.Second, func() bool { return len(fake.stream(second).frames) > tapRate/4 })
	if d := int(fake.stream(second).frames[0] - uint16(from)); d < tapRate*3/10 || d > tapRate*11/10 { // frames count mod 65536
		t.Fatalf("resumed %d frames into the first stream, not 0.3-1.1 s", d)
	}
	if resp, err := http.Get(first); err != nil || resp.StatusCode != 404 {
		t.Fatalf("the old path: %v %v", resp, err)
	}

	// A seek: a new LOAD at once, its stream from the jump.
	time.Sleep(300 * time.Millisecond)
	at := flt.jump()
	waitFor(t, "the seek's LOAD", 2*time.Second, func() bool { return len(fake.sent(nsMedia, "LOAD")) == 3 })
	third := loadURL(fake.sent(nsMedia, "LOAD")[2])
	waitFor(t, "frames after the seek", 3*time.Second, func() bool { return len(fake.stream(third).frames) > tapRate/4 })
	fs := fake.stream(third).frames
	for i, v := range fs {
		if v != uint16(at+uint32(i)) {
			t.Fatalf("after the seek frame %d is %d, not %d", i, v, uint16(at+uint32(i)))
		}
	}
	waitFor(t, "the earlier stream's end", 2*time.Second, func() bool { return fake.stream(second).ended })

	// The path is a token: a wrong one is refused. A second GET of the stream ends the first reader.
	bad := third[:len(third)-5] + "x.wav"
	if resp, err := http.Get(bad); err != nil || resp.StatusCode != 404 {
		t.Fatalf("a wrong token: %v %v", resp, err)
	}
	resp, err := http.Get(third)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("%v %v", resp, err)
	}
	waitFor(t, "the first reader's end", 2*time.Second, func() bool { return fake.stream(third).ended })
	if h := make([]byte, castWAVHeader); func() bool { _, err := io.ReadFull(resp.Body, h); return err != nil }() {
		t.Fatal("no header for the second reader")
	}
	resp.Body.Close()

	// The speaker drops the connection: the Q2 aloud at once, a dropout noted, connected again.
	seq := tp.u32(offSpkSeq)
	fake.mu.Lock()
	fake.conn.Close()
	fake.mu.Unlock()
	waitFor(t, "the unmute", time.Second, func() bool { return tp.u32(offMute) == 0 && tp.u32(offState) != castOn })
	if d := e.dropouts(time.Now()); !strings.HasPrefix(d, "1 dropout; the last, just now: the connection to Kitchen ended") {
		t.Fatalf("the page says %q", d)
	}
	waitFor(t, "a new LOAD after the drop", 6*time.Second, func() bool { return len(fake.sent(nsMedia, "LOAD")) == 4 })
	waitFor(t, "the mute again", 3*time.Second, func() bool { return tp.u32(offMute) == 1 && tp.u32(offState) == castOn })
	if tp.u32(offSpkSeq) <= seq {
		t.Fatal("the speaker's level not given again")
	}

	// This Q2: the speaker's player and app stopped, the connection closed, the Q2 aloud.
	e.choose(nil)
	if tp.u32(offMute) != 0 || tp.u32(offState) != castOff {
		t.Fatal("still muted after letting go")
	}
	waitFor(t, "CLOSE", 2*time.Second, func() bool { return len(fake.sent(nsConnection, "CLOSE")) == 2 })
	if len(fake.sent(nsMedia, "STOP")) != 2 || len(fake.sent(nsReceiver, "STOP")) != 1 ||
		fake.sent(nsReceiver, "STOP")[0].body["sessionId"] != "sess-1" {
		t.Fatal("not stopped")
	}
	close(stop)
	<-done
}

// TestCastFailedStart: a speaker refusing each LOAD never mutes the Q2; each failure is noted and
// tried again a little later each time.
func TestCastFailedStart(t *testing.T) {
	dir := t.TempDir()
	tp, err := openTap(filepath.Join(dir, "q2cast"))
	if err != nil {
		t.Fatal(err)
	}
	flt := &filter{t: tp, id: 1, stop: make(chan struct{})}
	defer close(flt.stop)
	flt.set(true)
	go flt.run()
	fake := newCastFake(t)
	fake.fail = 2
	e := newEngine(tp, engineOptions{track: filepath.Join(dir, "track"), delayMS: func() int { return 1000 }})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { e.run(stop); close(done) }()
	defer func() { close(stop); <-done }()
	e.choose(&speaker{Name: "Kitchen", IP: "127.0.0.1", Port: fake.port(), Cast: true})
	end := time.Now().Add(5 * time.Second)
	for len(fake.sent(nsMedia, "LOAD")) < 2 || time.Now().Before(end) {
		if tp.u32(offMute) != 0 || tp.u32(offState) == castOn {
			t.Fatal("muted by a refused LOAD")
		}
		if time.Now().After(end.Add(5 * time.Second)) {
			t.Fatal("no second LOAD")
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.mu.Lock()
	retries := e.retries
	e.mu.Unlock()
	if retries != 2 || len(fake.sent(nsMedia, "LOAD")) != 2 {
		t.Fatalf("%d retries, %d LOADs", retries, len(fake.sent(nsMedia, "LOAD")))
	}
	if d := e.dropouts(time.Now()); !strings.HasPrefix(d, "2 dropouts; the last, just now: Kitchen: it refused the audio") {
		t.Fatalf("the page says %q", d)
	}
}

// castUp plays the simulated filter on a fake Cast speaker until the Q2 is muted for it.
func castUp(t *testing.T) (*tap, *filter, *castFake, *engine) {
	t.Helper()
	dir := t.TempDir()
	tp, err := openTap(filepath.Join(dir, "q2cast"))
	if err != nil {
		t.Fatal(err)
	}
	flt := &filter{t: tp, id: 1, stop: make(chan struct{})}
	flt.set(true)
	go flt.run()
	fake := newCastFake(t)
	close(fake.gate)
	e := newEngine(tp, engineOptions{track: filepath.Join(dir, "track"), delayMS: func() int { return 1000 }})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { e.run(stop); close(done) }()
	t.Cleanup(func() { close(stop); <-done; close(flt.stop) })
	e.choose(&speaker{Name: "Kitchen", IP: "127.0.0.1", Port: fake.port(), Cast: true})
	waitFor(t, "the mute", 5*time.Second, func() bool { return tp.u32(offMute) == 1 && tp.u32(offState) == castOn })
	return tp, flt, fake, e
}

// letGo waits for the speaker let go for good: the Q2 aloud, nothing chosen, the page saying why, and
// no new connection.
func castLetGo(t *testing.T, tp *tap, fake *castFake, e *engine, line string) {
	t.Helper()
	waitFor(t, "letting go", 2*time.Second, func() bool { return tp.u32(offMute) == 0 && tp.u32(offState) == castOff && !e.active() })
	if _, l, _ := e.state(); l != line {
		t.Fatalf("the page says %q", l)
	}
	time.Sleep(3500 * time.Millisecond) // past the first retry's wait
	fake.mu.Lock()
	conns := fake.conns
	fake.mu.Unlock()
	if conns != 1 || len(fake.sent(nsReceiver, "LAUNCH")) != 1 || tp.u32(offState) != castOff {
		t.Fatalf("connected again: %d connections", conns)
	}
}

// TestCastSpeakerStops: paused or stopped on the speaker itself, the speaker is let go.
func TestCastSpeakerStops(t *testing.T) {
	for _, c := range []struct{ state, reason string }{{"PAUSED", ""}, {"IDLE", "CANCELLED"}, {"IDLE", "INTERRUPTED"}} {
		t.Run(c.state+c.reason, func(t *testing.T) {
			tp, _, fake, e := castUp(t)
			fake.pushMedia(1, c.state, c.reason, 2)
			castLetGo(t, tp, fake, e, "Kitchen stopped")
			if d := e.dropouts(time.Now()); d != "" {
				t.Fatalf("noted: %q", d)
			}
		})
	}
}

// TestCastTaken: another app taking the speaker while it plays lets it go, never relaunched; our app
// closed while the Q2 is paused (the receiver's idle timeout) drops the link quietly until Play.
func TestCastTaken(t *testing.T) {
	t.Run("playing", func(t *testing.T) {
		tp, _, fake, e := castUp(t)
		fake.mu.Lock()
		fake.app = "233637DE" // YouTube
		fake.mu.Unlock()
		fake.pushReceiver()
		castLetGo(t, tp, fake, e, "Another app is playing on Kitchen")
		if len(fake.sent(nsReceiver, "STOP")) != 0 {
			t.Fatal("the other app stopped")
		}
	})
	t.Run("paused", func(t *testing.T) {
		tp, flt, fake, e := castUp(t)
		flt.set(false)
		waitFor(t, "STOP", 2*time.Second, func() bool { return len(fake.sent(nsMedia, "STOP")) == 1 })
		fake.mu.Lock()
		fake.app = ""
		fake.mu.Unlock()
		fake.pushReceiver()
		waitFor(t, "the unmute", 2*time.Second, func() bool { return tp.u32(offMute) == 0 && tp.u32(offState) != castOn })
		time.Sleep(3500 * time.Millisecond)
		fake.mu.Lock()
		conns := fake.conns
		fake.mu.Unlock()
		if conns != 1 || !e.active() || e.dropouts(time.Now()) != "" {
			t.Fatalf("%d connections, chosen %v, %q", conns, e.active(), e.dropouts(time.Now()))
		}
		flt.set(true)
		waitFor(t, "a new LOAD at Play", 5*time.Second, func() bool { return len(fake.sent(nsMedia, "LOAD")) == 2 })
		waitFor(t, "the mute again", 3*time.Second, func() bool { return tp.u32(offMute) == 1 && tp.u32(offState) == castOn })
		fake.mu.Lock()
		conns = fake.conns
		fake.mu.Unlock()
		if conns != 2 {
			t.Fatalf("%d connections", conns)
		}
	})
}
