package main

import (
	"bufio"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Google Cast speakers (Chromecast, Google Home and Nest speakers, Cast groups): CASTV2 over TLS to
// the speaker's port (pychromecast's socket_client.py), its Default Media Receiver told to LOAD an
// endless WAV of the tap that this app serves over HTTP. The speaker buffers seconds of it and Cast
// has no shared clock, so there is no fixed delay: a pause STOPs the speaker's player and ends the
// stream, Play and each seek or skip LOAD a new one. The Q2 is muted from the first LOAD the speaker
// buffers or plays, as AirPlay mutes from its first start.

const (
	castType      = "_googlecast._tcp.local."
	castApp       = "CC1AD845" // the Default Media Receiver
	nsConnection  = "urn:x-cast:com.google.cast.tp.connection"
	nsHeartbeat   = "urn:x-cast:com.google.cast.tp.heartbeat"
	nsReceiver    = "urn:x-cast:com.google.cast.receiver"
	nsMedia       = "urn:x-cast:com.google.cast.media"
	castPing      = 5 * time.Second
	castSilent    = 15 * time.Second // nothing from the speaker this long: lost
	castLaunch    = 15 * time.Second // its player not started by then: lost
	castFetch     = 10 * time.Second // a LOAD's stream not fetched by then: a failed start
	castWrite     = time.Second      // a write to the speaker never holds the beat longer
	castPark      = 2 * time.Minute  // paused this long: the link closed until Play, as cliairplay parks
	castFrameMax  = 64 << 10
	castWAVHeader = 44
)

// CastMessage (cast_channel.proto): just its fields 1-6, payload_type 0 (a string).

type castMsg struct{ src, dst, ns, payload string }

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func appendString(b []byte, field int, s string) []byte {
	b = appendVarint(b, uint64(field)<<3|2)
	b = appendVarint(b, uint64(len(s)))
	return append(b, s...)
}

// encode is the message as a frame: its length, 4 bytes big-endian, then the message.
func (m castMsg) encode() []byte {
	b := []byte{0, 0, 0, 0, 1 << 3, 0} // protocol_version CASTV2_1_0
	b = appendString(b, 2, m.src)
	b = appendString(b, 3, m.dst)
	b = appendString(b, 4, m.ns)
	b = append(b, 5<<3, 0) // payload_type STRING
	b = appendString(b, 6, m.payload)
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	return b
}

var errProto = errors.New("cast: malformed message")

func varint(b []byte) (uint64, int) {
	var v uint64
	for i := 0; i < len(b) && i < 10; i++ {
		v |= uint64(b[i]&0x7f) << (7 * i)
		if b[i] < 0x80 {
			return v, i + 1
		}
	}
	return 0, 0
}

// decodeCast reads a message (without its length); fields it doesn't use are skipped.
func decodeCast(b []byte) (castMsg, error) {
	var m castMsg
	for len(b) > 0 {
		tag, n := varint(b)
		if n == 0 {
			return m, errProto
		}
		b = b[n:]
		switch tag & 7 {
		case 0:
			if _, n = varint(b); n == 0 {
				return m, errProto
			}
		case 1:
			n = 8
		case 5:
			n = 4
		case 2:
			l, k := varint(b)
			if k == 0 || l > uint64(len(b)-k) {
				return m, errProto
			}
			s := string(b[k : k+int(l)])
			switch tag >> 3 {
			case 2:
				m.src = s
			case 3:
				m.dst = s
			case 4:
				m.ns = s
			case 6:
				m.payload = s
			}
			n = k + int(l)
		default:
			return m, errProto
		}
		if n > len(b) {
			return m, errProto
		}
		b = b[n:]
	}
	return m, nil
}

// castConn is the TLS connection to a speaker, dialled and read aside: the engine takes its events.
type castConn struct {
	events chan castEvent
	done   chan struct{}
	mu     sync.Mutex
	conn   net.Conn
	req    int
}

type castEvent struct {
	up  bool // connected
	msg castMsg
	err error
}

// dialCast connects to the speaker. Cast devices present self-signed certificates and senders don't
// authenticate the device, so the certificate isn't checked.
func dialCast(ip string, port int) *castConn {
	c := &castConn{events: make(chan castEvent, 64), done: make(chan struct{})}
	go func() {
		d := &net.Dialer{Timeout: 5 * time.Second}
		conn, err := tls.DialWithDialer(d, "tcp", net.JoinHostPort(ip, strconv.Itoa(port)), &tls.Config{InsecureSkipVerify: true})
		if err != nil {
			c.put(castEvent{err: err})
			return
		}
		c.mu.Lock()
		c.conn = conn
		c.mu.Unlock()
		select {
		case <-c.done:
			conn.Close()
			return
		default:
		}
		c.put(castEvent{up: true})
		r := bufio.NewReader(conn)
		for {
			var n [4]byte
			if _, err := io.ReadFull(r, n[:]); err != nil {
				c.put(castEvent{err: err})
				return
			}
			l := binary.BigEndian.Uint32(n[:])
			if l > castFrameMax {
				c.put(castEvent{err: errProto})
				return
			}
			b := make([]byte, l)
			if _, err := io.ReadFull(r, b); err != nil {
				c.put(castEvent{err: err})
				return
			}
			m, err := decodeCast(b)
			if err != nil {
				c.put(castEvent{err: err})
				return
			}
			c.put(castEvent{msg: m})
		}
	}()
	return c
}

func (c *castConn) put(ev castEvent) {
	select {
	case c.events <- ev:
	case <-c.done:
	}
}

// send writes a JSON message from sender-0; a requestId is added unless noID. It never blocks past
// castWrite: a failed write closes the connection, and the reader reports it.
func (c *castConn) send(dst, ns string, v map[string]any, noID bool) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return 0
	}
	id := 0
	if !noID {
		c.req++
		id = c.req
		v["requestId"] = id
	}
	b, _ := json.Marshal(v)
	c.conn.SetWriteDeadline(time.Now().Add(castWrite))
	if _, err := c.conn.Write(castMsg{"sender-0", dst, ns, string(b)}.encode()); err != nil {
		c.conn.Close()
	}
	return id
}

func (c *castConn) close() {
	select {
	case <-c.done:
		return
	default:
		close(c.done)
	}
	c.mu.Lock()
	if c.conn != nil {
		c.conn.Close()
	}
	c.mu.Unlock()
}

func (c *castConn) localIP() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if a, ok := c.conn.LocalAddr().(*net.TCPAddr); ok {
		return a.IP.String()
	}
	return ""
}

// castStream is the WAV the speaker fetches: one path a LOAD, its random token tok (none: no stream),
// the tap from frame from on. Any other path is refused, and only the latest GET of the stream reads
// it (gen).
type castStream struct {
	t       *tap
	l       net.Listener
	mu      sync.Mutex
	tok     string
	from    uint32
	art     string
	fetched bool
	gen     int
}

func serveCast(t *tap, ip string) (*castStream, error) {
	l, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
	if err != nil {
		return nil, err
	}
	s := &castStream{t: t, l: l}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	return s, nil
}

func (s *castStream) port() int { return s.l.Addr().(*net.TCPAddr).Port }

// set makes a new stream current, under a new token, which it returns; "" ends it.
func (s *castStream) set(on bool, from uint32, art string) string {
	tok := ""
	if on {
		b := make([]byte, 8)
		rand.Read(b)
		tok = hex.EncodeToString(b)
	}
	s.mu.Lock()
	s.tok, s.from, s.art, s.fetched = tok, from, art, false
	s.gen++
	s.mu.Unlock()
	return tok
}

// state is where the stream starts (where its reader started), and whether the speaker fetched it.
func (s *castStream) state() (from uint32, fetched bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.from, s.fetched
}

func (s *castStream) current(gen int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen == gen
}

// wavHeader is 44.1 kHz 16-bit stereo PCM with its lengths unknown (0xffffffff), as ffmpeg writes a
// WAV to a pipe (libavformat/wavenc.c).
func wavHeader() []byte {
	b := []byte("RIFF\xff\xff\xff\xffWAVEfmt ")
	b = binary.LittleEndian.AppendUint32(b, 16)
	b = binary.LittleEndian.AppendUint16(b, 1) // PCM
	b = binary.LittleEndian.AppendUint16(b, 2)
	b = binary.LittleEndian.AppendUint32(b, tapRate)
	b = binary.LittleEndian.AppendUint32(b, tapRate*4)
	b = binary.LittleEndian.AppendUint16(b, 4)
	b = binary.LittleEndian.AppendUint16(b, 16)
	return append(b, "data\xff\xff\xff\xff"...)
}

// serve answers one request: GET or HEAD of /N.wav or /art/N, as pulseaudio-dlna's stream server
// does: no Content-Length, the body ends when the connection closes, a Range ignored. A second GET of
// the stream gets the tap from what plays now, as pulseaudio-dlna starts a new stream for each.
func (s *castStream) serve(c net.Conn) {
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(io.LimitReader(c, 8<<10))
	line, err := r.ReadString('\n')
	if err != nil {
		return
	}
	for {
		h, err := r.ReadString('\n')
		if err != nil {
			return
		}
		if h == "\r\n" || h == "\n" {
			break
		}
	}
	f := strings.Fields(line)
	if len(f) < 2 || (f[0] != "GET" && f[0] != "HEAD") {
		io.WriteString(c, "HTTP/1.0 405 Method Not Allowed\r\nConnection: close\r\n\r\n")
		return
	}
	get := f[0] == "GET"
	s.mu.Lock()
	tok, from, art, gen := s.tok, s.from, s.art, 0
	wav := tok != "" && f[1] == "/"+tok+".wav"
	if wav && get {
		// A second GET starts from what plays now; a first that comes late, from the oldest frame
		// still safely in the ring.
		if h := s.t.head().seq; s.fetched || int32(h-from) > tapRing-2*tapRate {
			from = h
			s.from = from
		}
		s.fetched = true
		s.gen++ // an earlier reader ends
		gen = s.gen
	}
	s.mu.Unlock()
	switch {
	case wav:
		io.WriteString(c, "HTTP/1.0 200 OK\r\nContent-Type: audio/wav\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n")
		if get {
			s.stream(c, gen, from)
		}
	case tok != "" && f[1] == "/art/"+tok && art != "":
		b, err := readAll(art, artMax)
		if err != nil || imageType(b) == "" {
			io.WriteString(c, "HTTP/1.0 404 Not Found\r\nConnection: close\r\n\r\n")
			return
		}
		fmt.Fprintf(c, "HTTP/1.0 200 OK\r\nContent-Type: %s\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", imageType(b), len(b))
		if get {
			c.SetWriteDeadline(time.Now().Add(10 * time.Second))
			c.Write(b)
		}
	default:
		io.WriteString(c, "HTTP/1.0 404 Not Found\r\nConnection: close\r\n\r\n")
	}
}

// stream writes the tap from frame from on, in batchMS bursts as the ring fills (the radio dozes
// between them), until a newer reader or stream takes over, the speaker stops reading, or it falls a
// ring behind.
func (s *castStream) stream(c net.Conn, gen int, from uint32) {
	buf := wavHeader()
	for {
		if !s.current(gen) {
			return
		}
		h := s.t.head()
		k := int(int32(h.seq - from))
		if k > tapRing-tapRate {
			return
		}
		if k > 0 {
			buf = s.t.frames(buf, from, k)
			from += uint32(k)
		}
		if len(buf) > 0 {
			c.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := c.Write(buf); err != nil {
				return
			}
			buf = buf[:0]
		}
		time.Sleep(batchMS * time.Millisecond)
	}
}

func (s *castStream) close() {
	s.set(false, 0, "")
	s.l.Close()
}

// castSession is a connection to a Cast speaker, the engine's (under its mu).
type castSession struct {
	sp        speaker
	c         *castConn
	st        *castStream
	up        bool      // connected
	since     time.Time // dialled, then connected
	heard     time.Time // the speaker's last message
	pinged    time.Time
	levelSeen bool   // its volume taken, from the first RECEIVER_STATUS
	launchReq int    // the LAUNCH's requestId: its answer names the player started for us
	transport string // that player's, once launched
	session   string
	started   bool // a LOAD buffered or played: the Q2 muted
	loaded    bool // a LOAD stands (not stopped)
	loadReq   int  // its requestId
	loadAt    time.Time
	media     int    // its mediaSessionId, once the speaker says
	from      uint32 // the frame its stream starts at
	jumps     uint32
	paused    uint32    // where to go on from at Play: what the speaker last played
	stopped   time.Time // since when nothing stands (parked after castPark)
	volume    int32     // the level last sent or taken
	volReq    int       // the last SET_VOLUME's requestId
	volAt     time.Time // and when it went
	echo      int32     // the speaker's own rounding of volume, from its answer
	given     time.Time // a level set on the speaker given to demo, not yet shown back
	ct        float64   // currentTime the speaker last said, s into the LOAD's stream
	ctAt      time.Time
	running   bool      // PLAYING then
	buffering time.Time // since when it says BUFFERING
	lastPos   time.Time
}

// castBegin dials the chosen Cast speaker; the speaker's volume until it says its own is the one it
// had last from the Q2, else 35.
func (e *engine) castBegin(now time.Time, h head) {
	sp := *e.want
	vol := 35
	if v, ok := e.levels[sp.Name]; ok {
		vol = v
	}
	e.c = &castSession{sp: sp, c: dialCast(sp.IP, sp.Port), since: now, heard: now, jumps: h.jumps,
		volume: int32(vol), echo: int32(vol), stopped: now}
	e.t.setLevel(clampVolume(vol))
	e.t.setSpeaker(sp.Name)
	e.status = "Connecting to " + sp.Name + "…"
}

// played is the frame the speaker plays now, as it last said.
func (c *castSession) played(now time.Time) uint32 {
	at := c.ct
	if c.running {
		at += now.Sub(c.ctAt).Seconds()
	}
	return c.from + uint32(at*tapRate)
}

// castStep is step for a Cast speaker: beats as the AirPlay path does, takes the speaker's messages,
// then LOADs, STOPs, sets the volume and writes the place for the lyrics.
func (e *engine) castStep(now time.Time, monoNow int64, h head) {
	t := e.t
	if e.c == nil {
		if e.castIdle && t.status() != playPlaying { // let go while paused: connected again at Play
			t.beat(monoNow, false, castConnecting)
			return
		}
		e.castIdle = false
		if now.Before(e.retryAt) {
			t.beat(monoNow, false, castConnecting)
			return
		}
		e.castBegin(now, h)
	}
	c := e.c
	state := castConnecting
	if c.started {
		state = castOn
	}
	t.beat(monoNow, c.started, state)
	e.castEvents(now, h)
	if e.c == nil {
		return
	}
	switch {
	case now.Sub(c.heard) > castSilent:
		e.castLost(now, "it stopped answering")
		return
	case c.transport == "" && now.Sub(c.since) > castLaunch:
		e.castLost(now, "its player didn't start")
		return
	case !c.loaded && t.status() != playPlaying && now.Sub(c.stopped) > castPark:
		e.castRelease(now, true, true, "") // paused long: the link closed until Play
		return
	}
	if c.up && now.Sub(c.pinged) >= castPing {
		c.pinged = now
		c.c.send("receiver-0", nsHeartbeat, map[string]any{"type": "PING"}, true)
		if c.loaded {
			c.c.send(c.transport, nsMedia, map[string]any{"type": "GET_STATUS"}, false)
		}
	}
	if c.transport == "" {
		return
	}
	play := t.status() == playPlaying && !h.dsd
	if c.loaded {
		var fetched bool
		c.from, fetched = c.st.state()
		switch {
		case !play:
			e.castStop(now, h)
		case h.jumps != c.jumps:
			c.jumps = h.jumps
			e.castLoad(now, h.jumpSeq)
		case !fetched && now.Sub(c.loadAt) > castFetch:
			e.castLost(now, "it didn't fetch the audio")
			return
		case !c.buffering.IsZero() && now.Sub(c.buffering) > castSilent:
			e.castLost(now, "it stopped playing")
			return
		}
	} else if play && monoNow-h.stamp < int64(500*time.Millisecond) {
		from := c.paused
		if c.loadReq == 0 { // the first: from what plays now
			from = h.seq
		}
		if h.jumps != c.jumps {
			c.jumps, from = h.jumps, h.jumpSeq
		}
		if int32(h.seq-from) > tapRing-2*tapRate || int32(h.seq-from) < 0 {
			from = h.seq
		}
		e.castLoad(now, from)
	}
	if h.dsd && t.status() == playPlaying {
		e.status = "DSD plays on the Q2 only"
	} else if c.started {
		e.status = "Playing on " + c.sp.Name
	}
	if !c.started {
		return
	}
	if v := t.volume(); !c.given.IsZero() && (v == c.volume || now.Sub(c.given) > time.Second) {
		c.given = time.Time{} // demo shows the speaker's level: the wheel goes on from it
	}
	if v := t.volume(); v >= 0 && v != c.volume && c.given.IsZero() { // demo's -1: not the speaker's yet
		c.volume = v
		c.volAt = now
		c.volReq = c.c.send("receiver-0", nsReceiver, map[string]any{"type": "SET_VOLUME",
			"volume": map[string]any{"level": float64(clampVolume(int(v))) / 100}}, false)
		e.levels[c.sp.Name] = clampVolume(int(v))
		e.levelsChanged = true
	}
	if now.Sub(c.lastPos) >= positionEvery && !c.ctAt.IsZero() {
		c.lastPos = now
		if c.loaded {
			id, pts := e.place(c.played(now))
			t.position(pts, id, c.running, monoNow)
		} else { // stopped: it stands where the speaker stopped
			id, pts := e.place(c.paused)
			t.position(pts, id, false, monoNow)
		}
	}
}

// castLoad makes a new stream from frame from and LOADs it, with the playing song's tags and cover.
// ponytail: a display speaker keeps the earlier song's title when one song runs into the next, until
// the next pause, skip or seek: the Default Media Receiver takes tags only with a LOAD. A receiver app
// of our own, taking them by message, would lift it.
func (e *engine) castLoad(now time.Time, from uint32) {
	c := e.c
	tags := readTrack(e.opt.track)
	art := ""
	if p := tags["path"]; strings.HasPrefix(p, "/") && e.opt.artFile != "" {
		art = findArt(p, e.opt.artFile)
	}
	tok := c.st.set(true, from, art)
	base := "http://" + net.JoinHostPort(c.c.localIP(), strconv.Itoa(c.st.port()))
	meta := map[string]any{"metadataType": 3, "title": tags["title"], "artist": tags["artist"], "albumName": tags["album"]}
	if art != "" {
		meta["images"] = []any{map[string]any{"url": base + "/art/" + tok}}
	}
	c.loadReq = c.c.send(c.transport, nsMedia, map[string]any{"type": "LOAD", "sessionId": c.session,
		"autoplay": true, "currentTime": 0, "media": map[string]any{
			"contentId": base + "/" + tok + ".wav", "contentType": "audio/wav",
			"streamType": "LIVE", "metadata": meta}}, false)
	c.loaded, c.loadAt, c.media, c.from = true, now, 0, from
	c.ct, c.ctAt, c.running, c.buffering = 0, time.Time{}, false, time.Time{}
}

// castStop stops the speaker's player (the app and the connection kept) and ends the stream. Play
// goes on from what the speaker last played, so what it held but hadn't played is heard then.
func (e *engine) castStop(now time.Time, h head) {
	c := e.c
	if c.media != 0 {
		c.c.send(c.transport, nsMedia, map[string]any{"type": "STOP", "mediaSessionId": c.media, "sessionId": c.session}, false)
	}
	c.st.set(false, 0, "")
	c.paused = c.from
	if !c.ctAt.IsZero() {
		c.paused = c.played(now)
	}
	if int32(h.seq-c.paused) < 0 {
		c.paused = h.seq
	}
	c.loaded, c.running, c.buffering, c.stopped = false, false, time.Time{}, now
}

// castEvents takes the speaker's messages.
func (e *engine) castEvents(now time.Time, h head) {
	c := e.c
	for {
		var ev castEvent
		select {
		case ev = <-c.c.events:
		default:
			return
		}
		if ev.err != nil {
			why := "the connection ended"
			if !c.up {
				why = "can't connect: " + ev.err.Error()
			}
			e.castLost(now, why)
			return
		}
		c.heard = now
		if ev.up {
			st, err := serveCast(e.t, c.c.localIP())
			if err != nil {
				e.castLost(now, err.Error())
				return
			}
			c.st, c.up, c.since = st, true, now
			c.c.send("receiver-0", nsConnection, map[string]any{"type": "CONNECT", "origin": map[string]any{}, "userAgent": "Q2 Pod"}, true)
			c.c.send("receiver-0", nsReceiver, map[string]any{"type": "GET_STATUS"}, false)
			c.launchReq = c.c.send("receiver-0", nsReceiver, map[string]any{"type": "LAUNCH", "appId": castApp}, false)
			continue
		}
		var m struct {
			Type      string          `json:"type"`
			RequestID int             `json:"requestId"`
			Reason    string          `json:"reason"`
			Status    json.RawMessage `json:"status"`
		}
		if json.Unmarshal([]byte(ev.msg.payload), &m) != nil {
			continue
		}
		switch ev.msg.ns + " " + m.Type {
		case nsHeartbeat + " PING":
			c.c.send(ev.msg.src, nsHeartbeat, map[string]any{"type": "PONG"}, true)
		case nsConnection + " CLOSE":
			if ev.msg.src == "receiver-0" {
				e.castLost(now, "it closed the connection")
				return
			}
			if ev.msg.src == c.transport { // its player ended: stopped on the speaker, or another app
				e.castRelease(now, false, !c.loaded, c.sp.Name+" stopped")
				return
			}
		case nsReceiver + " LAUNCH_ERROR":
			e.castLost(now, "its player didn't start: "+m.Reason)
			return
		case nsReceiver + " RECEIVER_STATUS":
			if !e.castReceiver(now, m.RequestID, m.Status) {
				return
			}
		case nsMedia + " LOAD_FAILED", nsMedia + " INVALID_REQUEST":
			if c.loaded && m.RequestID == c.loadReq {
				e.castLost(now, "it refused the audio")
				return
			}
		case nsMedia + " MEDIA_STATUS":
			if !e.castMedia(now, h, m.RequestID, m.Status) {
				return
			}
		}
	}
}

// castReceiver takes a RECEIVER_STATUS: the speaker's volume, and the player launched for us (only
// the one answering our LAUNCH, never another sender's). Our player gone or replaced, the speaker is
// let go. False when the session ended.
func (e *engine) castReceiver(now time.Time, req int, raw json.RawMessage) bool {
	c := e.c
	var st struct {
		Volume struct {
			Level *float64 `json:"level"`
		} `json:"volume"`
		Applications []struct {
			AppID       string `json:"appId"`
			TransportID string `json:"transportId"`
			SessionID   string `json:"sessionId"`
		} `json:"applications"`
	}
	if json.Unmarshal(raw, &st) != nil {
		return true
	}
	if l := st.Volume.Level; l != nil {
		v := int32(clampVolume(int(math.Round(*l * 100))))
		switch {
		case !c.started && !c.levelSeen: // its own volume, given to demo as the speaker starts
			c.levelSeen = true
			c.volume, c.echo = v, v
			e.t.setLevel(int(v))
		case !c.started:
		case (req != 0 && req == c.volReq) || now.Sub(c.volAt) < time.Second: // ours, as the speaker rounds it
			c.echo = v
		case v != c.volume && v != c.echo: // set on the speaker itself: the Q2 shows it, sends nothing
			c.volume, c.echo, c.given = v, v, now
			e.t.setLevel(int(v))
			e.levels[c.sp.Name] = int(v)
			e.levelsChanged = true
		}
	}
	ours := false
	for _, a := range st.Applications {
		if a.AppID != castApp || a.TransportID == "" {
			continue
		}
		if c.transport == "" && c.launchReq != 0 && (req == c.launchReq || req == 0) {
			c.transport, c.session = a.TransportID, a.SessionID
			c.c.send(c.transport, nsConnection, map[string]any{"type": "CONNECT", "origin": map[string]any{}, "userAgent": "Q2 Pod"}, true)
		}
		ours = ours || (a.TransportID == c.transport && a.SessionID == c.session)
	}
	if c.transport != "" && !ours {
		e.castRelease(now, false, !c.loaded, "Another app is playing on "+c.sp.Name)
		return false
	}
	return true
}

// castMedia takes a MEDIA_STATUS about the standing LOAD (its reply names the request, later ones its
// media session); others, an earlier LOAD's, are left. Paused or stopped on the speaker, the speaker is
// let go. False when the session ended.
func (e *engine) castMedia(now time.Time, h head, req int, raw json.RawMessage) bool {
	c := e.c
	var sts []struct {
		MediaSessionID int     `json:"mediaSessionId"`
		PlayerState    string  `json:"playerState"`
		IdleReason     string  `json:"idleReason"`
		CurrentTime    float64 `json:"currentTime"`
	}
	if !c.loaded || json.Unmarshal(raw, &sts) != nil {
		return true
	}
	for _, s := range sts {
		if req == c.loadReq && c.media == 0 {
			c.media = s.MediaSessionID
		}
		if s.MediaSessionID != c.media || c.media == 0 {
			continue
		}
		switch s.PlayerState {
		case "BUFFERING", "PLAYING":
			c.started = true
			c.ct, c.ctAt, c.running = s.CurrentTime, now, s.PlayerState == "PLAYING"
			if c.running {
				e.retries, c.buffering = 0, time.Time{}
			} else if c.buffering.IsZero() {
				c.buffering = now
			}
		case "PAUSED":
			e.castRelease(now, true, false, c.sp.Name+" stopped")
			return false
		case "IDLE":
			switch s.IdleReason {
			case "ERROR":
				e.castLost(now, "it couldn't play the audio")
				return false
			case "FINISHED": // the stream ended under it: a new one at the next step
				e.note(now, "the audio reached "+c.sp.Name+" too late (Wi-Fi)")
				e.castStop(now, h)
			default: // stopped on the speaker ("Hey Google, stop")
				c.loaded = false
				e.castRelease(now, true, false, c.sp.Name+" stopped")
				return false
			}
		}
	}
	return true
}

// castRelease ends the session without trying again: the speaker stopped or paused on its own side,
// another app took it, or the Q2 paused long. ours: our player is still there, so it's stopped too.
// park: the Q2 is paused, so the speaker is connected again at Play, nothing noted; else it is let go
// as "This Q2" does, why on the page. Either way the Q2 plays aloud again (paused, if nothing is
// connected, as Q2 Pod pauses it when a speaker is let go).
func (e *engine) castRelease(now time.Time, ours, park bool, why string) {
	c := e.c
	if !ours {
		c.session, c.loaded = "", false
	}
	c.letGo()
	e.c = nil
	e.t.stop()
	if park {
		e.castIdle = true
		e.status = c.sp.Name + ": connects again at Play"
		return
	}
	e.want = nil
	e.status = why
}

// castLost: the connection to the speaker ended, or its start failed: the Q2 aloud again at once,
// tried again a little later each time, as the AirPlay path does.
func (e *engine) castLost(now time.Time, why string) {
	c := e.c
	e.c = nil
	c.c.close()
	if c.st != nil {
		c.st.close()
	}
	e.t.stop()
	if c.started {
		e.note(now, "the connection to "+c.sp.Name+" ended: "+why)
	} else if c.loadReq != 0 { // a failed start
		e.note(now, c.sp.Name+": "+why)
	}
	e.retries++
	wait := time.Duration(e.retries) * 3 * time.Second
	if wait > 30*time.Second {
		wait = 30 * time.Second
	}
	e.retryAt = now.Add(wait)
	e.status = c.sp.Name + ": " + why
}

// letGo stops the speaker's player and the launched app, and closes the connection.
func (c *castSession) letGo() {
	if c.up {
		if c.loaded && c.media != 0 {
			c.c.send(c.transport, nsMedia, map[string]any{"type": "STOP", "mediaSessionId": c.media, "sessionId": c.session}, false)
		}
		if c.session != "" {
			c.c.send("receiver-0", nsReceiver, map[string]any{"type": "STOP", "sessionId": c.session}, false)
		}
		if c.transport != "" {
			c.c.send(c.transport, nsConnection, map[string]any{"type": "CLOSE", "origin": map[string]any{}}, true)
		}
		c.c.send("receiver-0", nsConnection, map[string]any{"type": "CLOSE", "origin": map[string]any{}}, true)
	}
	c.c.close()
	if c.st != nil {
		c.st.close()
	}
}
