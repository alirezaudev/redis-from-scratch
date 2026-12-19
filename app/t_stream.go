package main

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
)

var (
	errInvalidStreamID = errors.New("Invalid stream ID specified as stream command argument")
	errStreamIDZero    = errors.New("The ID specified in XADD must be greater than 0-0")
	errStreamIDSmall   = errors.New("The ID specified in XADD is equal or smaller than the target stream top item")
)

type streamID struct {
	ms  uint64
	seq uint64
}

type streamEntry struct {
	id     streamID
	fields []string
}

type streamValue struct {
	lastID  streamID
	entries []streamEntry
}

func streamIDZero() streamID { return streamID{} }

func streamIDMax() streamID {
	return streamID{ms: math.MaxUint64, seq: math.MaxUint64}
}

func streamIDCompare(a, b streamID) int {
	if a.ms > b.ms {
		return 1
	}
	if a.ms < b.ms {
		return -1
	}
	if a.seq > b.seq {
		return 1
	}
	if a.seq < b.seq {
		return -1
	}
	return 0
}

func (a streamID) less(b streamID) bool {
	return streamIDCompare(a, b) < 0
}

// streamIDString formats id as <ms>-<seq>.
func streamIDString(id streamID) string {
	return strconv.FormatUint(id.ms, 10) + "-" + strconv.FormatUint(id.seq, 10)
}

// streamIncrID ok false if id wrapped from UINT64_MAX-UINT64_MAX.
func streamIncrID(id *streamID) (ok bool) {
	if id.seq == math.MaxUint64 {
		if id.ms == math.MaxUint64 {
			id.ms = 0
			id.seq = 0
			return false
		}
		id.ms++
		id.seq = 0
		return true
	}
	id.seq++
	return true
}

// streamNextID new id after last using wall-clock ms.
func streamNextID(last streamID, nowMs uint64) streamID {
	if nowMs > last.ms {
		return streamID{ms: nowMs, seq: 0}
	}
	next := last
	streamIncrID(&next)
	return next
}

// xaddIDInput is the result of parsing argv[2] for XADD.
type xaddIDInput struct {
	autoFull bool // "*"
	autoSeq  bool // "<ms>-*"
	id       streamID
}

// parseXAddID parses XADD id: "*", "<ms>-<seq>", or "<ms>-*". Rejects "-" and "+".
func parseXAddID(s string) (xaddIDInput, error) {
	if s == "*" {
		return xaddIDInput{autoFull: true}, nil
	}
	if s == "-" || s == "+" {
		return xaddIDInput{}, errInvalidStreamID
	}

	dash := strings.IndexByte(s, '-')
	if dash < 0 {
		return xaddIDInput{}, errInvalidStreamID
	}

	msStr := s[:dash]
	seqStr := s[dash+1:]
	if msStr == "" {
		return xaddIDInput{}, errInvalidStreamID
	}

	ms, err := strconv.ParseUint(msStr, 10, 64)
	if err != nil {
		return xaddIDInput{}, errInvalidStreamID
	}

	if seqStr == "*" {
		return xaddIDInput{
			autoSeq: true,
			id:      streamID{ms: ms, seq: 0},
		}, nil
	}

	seq, err := strconv.ParseUint(seqStr, 10, 64)
	if err != nil {
		return xaddIDInput{}, errInvalidStreamID
	}

	return xaddIDInput{
		id: streamID{ms: ms, seq: seq},
	}, nil
}

// streamResolveXAddID turns parseXAddID output + stream lastID into the entry id.
func streamResolveXAddID(in xaddIDInput, last streamID, nowMs uint64) (streamID, error) {
	if in.autoFull {
		return streamNextID(last, nowMs), nil
	}
	if in.autoSeq {
		if last.ms == in.id.ms {
			if last.seq == math.MaxUint64 {
				return streamID{}, errInvalidStreamID
			}
			return streamID{ms: last.ms, seq: last.seq + 1}, nil
		}
		return streamID{ms: in.id.ms, seq: 0}, nil
	}
	return in.id, nil
}

func parseRangeStreamID(s string, isEnd bool) (streamID, error) {
	if s == "-" {
		if isEnd {
			return streamID{}, errInvalidStreamID
		}
		return streamIDZero(), nil
	}

	if s == "+" {
		if !isEnd {
			return streamID{}, errInvalidStreamID
		}

		return streamIDMax(), nil
	}

	dash := strings.IndexByte(s, '-')
	if dash < 0 {
		ms, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return streamID{}, errInvalidStreamID
		}
		if isEnd {
			return streamID{ms: ms, seq: math.MaxUint64}, nil
		}
		return streamID{ms: ms, seq: 0}, nil
	}

	msStr := s[:dash]
	seqStr := s[dash+1:]
	if msStr == "" || seqStr == "" {
		return streamID{}, errInvalidStreamID
	}

	ms, err := strconv.ParseUint(msStr, 10, 64)
	if err != nil {
		return streamID{}, errInvalidStreamID
	}
	seq, err := strconv.ParseUint(seqStr, 10, 64)
	if err != nil {
		return streamID{}, errInvalidStreamID
	}
	return streamID{ms: ms, seq: seq}, nil
}

func streamEntriesRESP(entries []streamEntry) []byte {
	rows := make([][]byte, len(entries))
	for i, ent := range entries {
		idPart := appendBulkString(nil, []byte(streamIDString(ent.id)))
		fieldsPart := appendList(nil, ent.fields)
		rows[i] = appendRespArray(nil, [][]byte{idPart, fieldsPart})
	}
	return appendRespArray(nil, rows)
}

func (c *client) addReplyStreamRange(entries []streamEntry) {
	c.reply = append(c.reply, streamEntriesRESP(entries)...)
}

// addReplyXRead encodes XREAD: null if every stream is empty, else [[key, [entries...]], ...].
func (c *client) addReplyXRead(streams []struct {
	key     string
	entries []streamEntry
}) {
	any := false
	for _, s := range streams {
		if len(s.entries) > 0 {
			any = true
			break
		}
	}
	if !any {
		c.addReplyNullArray()
		return
	}
	rows := make([][]byte, len(streams))
	for i, s := range streams {
		keyPart := appendBulkString(nil, []byte(s.key))
		entriesPart := streamEntriesRESP(s.entries)
		rows[i] = appendRespArray(nil, [][]byte{keyPart, entriesPart})
	}
	c.reply = appendRespArray(c.reply, rows)
}

func xRangeCommand(c *client, argv [][]byte) error {
	start, err := parseRangeStreamID(string(argv[2]), false)
	if err != nil {
		return err
	}
	end, err := parseRangeStreamID(string(argv[3]), true)
	if err != nil {
		return err
	}

	entries, err := c.db.xrange(string(argv[1]), start, end)
	if err != nil {
		return err
	}

	c.addReplyStreamRange(entries)
	return nil
}

func xAddCommand(c *client, argv [][]byte) error {
	fields := bulkArgsToStrings(argv, 3)
	if len(fields) < 2 || len(fields)%2 != 0 {
		return errors.New("syntax error")
	}

	in, err := parseXAddID(string(argv[2]))
	if err != nil {
		return err
	}

	id, err := c.db.xadd(string(argv[1]), in, fields, uint64(time.Now().UnixMilli()))
	if err != nil {
		return err
	}

	c.addReplyBulk([]byte(streamIDString(id)))
	return nil
}

func xReadCommand(c *client, argv [][]byte) error {
	if len(argv) < 4 || !strings.EqualFold(string(argv[1]), "streams") {
		return errors.New("syntax error")
	}
	rest := len(argv) - 2
	if rest < 2 || rest%2 != 0 {
		return errors.New("syntax error")
	}
	n := rest / 2

	streams := make([]struct {
		key     string
		entries []streamEntry
	}, n)
	for i := range n {
		after, err := parseRangeStreamID(string(argv[2+n+i]), false)
		if err != nil {
			return err
		}
		entries, err := c.db.xread(string(argv[2+i]), after)
		if err != nil {
			return err
		}
		streams[i].key = string(argv[2+i])
		streams[i].entries = entries
	}

	c.addReplyXRead(streams)
	return nil
}
