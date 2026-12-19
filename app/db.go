package main

import (
	"errors"
	"math"
	"strconv"
	"time"
)

// errWrongType matches Redis shared.wrongtypeerr (no "ERR " prefix).
var errWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// errNotInteger is Redis incrDecr overflow / not-an-int reply (handler adds "ERR " prefix).
var errNotInteger = errors.New("value is not an integer or out of range")

// db is the keyspace (Redis calls the map "dict"). All access goes through
// the owner goroutine started in newDB; reqs is its mailbox.
type db struct {
	reqs chan request
}

// valueKind mirrors Redis robj.type (OBJ_STRING, OBJ_LIST, …).
type valueKind uint8

const (
	kindString valueKind = iota + 1
	kindList
	kindStream
)

// objTypeNames Index is valueKind - kindString.
var objTypeNames = [...]string{
	"string",
	"list",
	"stream",
}

// listWhere mirrors Redis LIST_HEAD / LIST_TAIL for pushGenericCommand.
type listWhere uint8

const (
	listHead listWhere = iota
	listTail
)

type entry struct {
	kind      valueKind
	str       string
	list      []string
	stream    streamValue
	expiresAt time.Time
}

type keyspaceState struct {
	dict     map[string]entry
	blockers map[string][]*blPopWaiter
	// watched maps key → clients watching it (Redis db->watched_keys).
	watched map[string]map[*client]struct{}
}

func touchWatchedKey(ks *keyspaceState, key string) {
	clients := ks.watched[key]
	if len(clients) == 0 {
		return
	}
	for c := range clients {
		c.markDirtyCAS()
	}
}

func addWatcher(ks *keyspaceState, key string, c *client) {
	if ks.watched[key] == nil {
		ks.watched[key] = make(map[*client]struct{})
	}
	ks.watched[key][c] = struct{}{}
}

func removeWatcher(ks *keyspaceState, key string, c *client) {
	clients := ks.watched[key]
	if len(clients) == 0 {
		return
	}
	delete(clients, c)
	if len(clients) == 0 {
		delete(ks.watched, key)
	}
}

type request interface {
	apply(ks *keyspaceState)
}

func newDB() *db {
	d := &db{reqs: make(chan request)}
	go d.loop()
	return d
}

func (d *db) loop() {
	ks := &keyspaceState{
		dict:     map[string]entry{},
		blockers: map[string][]*blPopWaiter{},
		watched:  map[string]map[*client]struct{}{},
	}
	for req := range d.reqs {
		req.apply(ks)
	}
}

// popListHead removes and returns the first element (BLPOP/LPOP head).
func popListHead(dict map[string]entry, key string) (elem string, ok bool) {
	e, exists := lookupKey(dict, key)
	if !exists || e.kind != kindList || len(e.list) == 0 {
		return "", false
	}
	elem = e.list[0]
	e.list = e.list[1:]
	if len(e.list) == 0 {
		delete(dict, key)
	} else {
		dict[key] = e
	}
	return elem, true
}

type blPopWaiter struct {
	keys      []string
	done      chan blPopWaitResult
	cancelled bool
}

type blPopWaitResult struct {
	elements []string
}

func removeBlPopWaiter(blockers map[string][]*blPopWaiter, w *blPopWaiter) {
	for _, key := range w.keys {
		q := blockers[key]
		for i, x := range q {
			if x == w {
				blockers[key] = append(q[:i], q[i+1:]...)
				break
			}
		}
		if len(blockers[key]) == 0 {
			delete(blockers, key)
		}
	}
}

func serveBlockedOnKey(ks *keyspaceState, key string) {
	for {
		q := ks.blockers[key]
		if len(q) == 0 {
			return
		}
		w := q[0]
		if w.cancelled {
			removeBlPopWaiter(ks.blockers, w)
			continue
		}
		elem, ok := popListHead(ks.dict, key)
		if !ok {
			return
		}
		removeBlPopWaiter(ks.blockers, w)
		w.done <- blPopWaitResult{elements: []string{key, elem}}
		return
	}
}

// lookupKey is lazy expiry on read (Redis: lookupKey → expireIfNeeded).
func lookupKey(dict map[string]entry, key string) (entry, bool) {
	e, ok := dict[key]
	if !ok {
		return entry{}, false
	}
	if !e.expiresAt.IsZero() && time.Now().After(e.expiresAt) {
		delete(dict, key)
		return entry{}, false
	}
	return e, true
}

// normalizeListRange maps LRANGE start/stop to slice bounds (Redis: lrangeCommand).
// Returns empty=true when the reply must be an empty array.
func normalizeListRange(start, stop int64, llen int) (from, to int, empty bool) {
	l := int64(llen)
	if start < 0 {
		start = l + start
	}
	if stop < 0 {
		stop = l + stop
	}
	if start < 0 {
		start = 0
	}
	if start > stop || start >= l {
		return 0, 0, true
	}
	if stop >= l {
		stop = l - 1
	}
	return int(start), int(stop), false
}

// --- SET ---

type setRequest struct {
	key       string
	val       string
	expiresAt time.Time
	reply     chan struct{}
}

func (req setRequest) apply(ks *keyspaceState) {
	ks.dict[req.key] = entry{
		kind:      kindString,
		str:       req.val,
		expiresAt: req.expiresAt,
	}
	touchWatchedKey(ks, req.key)
	req.reply <- struct{}{}
}

func (d *db) set(key, val string, ttl time.Duration) {
	reply := make(chan struct{}, 1)
	req := setRequest{key: key, val: val, reply: reply}
	if ttl > 0 {
		req.expiresAt = time.Now().Add(ttl)
	}
	d.reqs <- req
	<-reply
}

// --- GET ---

type getReply struct {
	val       string
	ok        bool
	wrongType bool
}

type getRequest struct {
	key   string
	reply chan getReply
}

func (req getRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		req.reply <- getReply{}
		return
	}
	if e.kind != kindString {
		req.reply <- getReply{wrongType: true}
		return
	}
	req.reply <- getReply{val: e.str, ok: true}
}

func (d *db) get(key string) (string, bool, error) {
	reply := make(chan getReply, 1)
	d.reqs <- getRequest{key: key, reply: reply}
	r := <-reply
	if r.wrongType {
		return "", false, errWrongType
	}
	if !r.ok {
		return "", false, nil
	}
	return r.val, true, nil
}

// objectTypeName is Redis getObjectTypeName for value kinds (missing keys use "none" in typeOf).
func objectTypeName(k valueKind) string {
	i := int(k - kindString)
	if i < 0 || i >= len(objTypeNames) {
		panic("unknown valueKind")
	}
	return objTypeNames[i]
}

// --- TYPE ---

type typeRequest struct {
	key   string
	reply chan string
}

func (req typeRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		req.reply <- "none"
		return
	}
	req.reply <- objectTypeName(e.kind)
}

func (d *db) typeOf(key string) string {
	reply := make(chan string, 1)
	d.reqs <- typeRequest{key: key, reply: reply}
	return <-reply
}

// --- XADD ---

type xaddReply struct {
	id        streamID
	wrongType bool
	idZero    bool
	idSmall   bool
	invalidID bool
}

type xaddRequest struct {
	key    string
	idIn   xaddIDInput
	fields []string
	nowMs  uint64
	reply  chan xaddReply
}

func (req xaddRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if ok && e.kind != kindStream {
		req.reply <- xaddReply{wrongType: true}
		return
	}

	var last streamID
	var s streamValue
	var expiresAt time.Time
	if ok {
		last = e.stream.lastID
		s = e.stream
		expiresAt = e.expiresAt
	}

	if !req.idIn.autoFull && !req.idIn.autoSeq {
		if req.idIn.id.ms == 0 && req.idIn.id.seq == 0 {
			req.reply <- xaddReply{idZero: true}
			return
		}
	}

	id, err := streamResolveXAddID(req.idIn, last, req.nowMs)
	if err != nil {
		req.reply <- xaddReply{invalidID: true}
		return
	}

	if streamIDCompare(id, last) <= 0 {
		req.reply <- xaddReply{idSmall: true}
		return
	}

	s.lastID = id
	s.entries = append(s.entries, streamEntry{
		id:     id,
		fields: append([]string(nil), req.fields...),
	})
	ks.dict[req.key] = entry{
		kind:      kindStream,
		stream:    s,
		expiresAt: expiresAt,
	}
	touchWatchedKey(ks, req.key)
	req.reply <- xaddReply{id: id}
}

func (d *db) xadd(key string, in xaddIDInput, fields []string, nowMs uint64) (streamID, error) {
	reply := make(chan xaddReply, 1)
	d.reqs <- xaddRequest{
		key:    key,
		idIn:   in,
		fields: fields,
		nowMs:  nowMs,
		reply:  reply,
	}
	r := <-reply
	switch {
	case r.wrongType:
		return streamID{}, errWrongType
	case r.idZero:
		return streamID{}, errStreamIDZero
	case r.idSmall:
		return streamID{}, errStreamIDSmall
	case r.invalidID:
		return streamID{}, errInvalidStreamID
	default:
		return r.id, nil
	}
}

// --- XRANGE ---

type xrangeReply struct {
	entries   []streamEntry
	wrongType bool
}

type xrangeRequest struct {
	key   string
	start streamID
	end   streamID
	reply chan xrangeReply
}

func (req xrangeRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		req.reply <- xrangeReply{}
		return
	}
	if e.kind != kindStream {
		req.reply <- xrangeReply{wrongType: true}
		return
	}
	if streamIDCompare(req.start, req.end) > 0 {
		req.reply <- xrangeReply{}
		return
	}

	var matched []streamEntry
	for _, ent := range e.stream.entries {
		if streamIDCompare(ent.id, req.start) < 0 {
			continue
		}
		if streamIDCompare(ent.id, req.end) > 0 {
			break
		}
		matched = append(matched, ent)
	}
	req.reply <- xrangeReply{entries: matched}
}

func (d *db) xrange(key string, start, end streamID) ([]streamEntry, error) {
	reply := make(chan xrangeReply, 1)
	d.reqs <- xrangeRequest{key: key, start: start, end: end, reply: reply}
	r := <-reply
	if r.wrongType {
		return nil, errWrongType
	}
	return r.entries, nil
}

// --- XREAD ---

type xreadReply struct {
	entries   []streamEntry
	wrongType bool
}

type xreadRequest struct {
	key   string
	after streamID
	reply chan xreadReply
}

func (req xreadRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		req.reply <- xreadReply{}
		return
	}
	if e.kind != kindStream {
		req.reply <- xreadReply{wrongType: true}
		return
	}

	var matched []streamEntry
	for _, ent := range e.stream.entries {
		if streamIDCompare(ent.id, req.after) <= 0 {
			continue
		}
		matched = append(matched, ent)
	}
	req.reply <- xreadReply{entries: matched}
}

func (d *db) xread(key string, after streamID) ([]streamEntry, error) {
	reply := make(chan xreadReply, 1)
	d.reqs <- xreadRequest{key: key, after: after, reply: reply}
	r := <-reply
	if r.wrongType {
		return nil, errWrongType
	}
	return r.entries, nil
}

// --- RPUSH ---

type pushReply struct {
	cnt       int
	wrongType bool
}

type pushRequest struct {
	key   string
	val   []string
	where listWhere
	reply chan pushReply
}

func (req pushRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if ok && e.kind != kindList {
		req.reply <- pushReply{wrongType: true}
		return
	}
	if ok {
		var newList []string
		if req.where == listHead {
			for i, j := 0, len(req.val)-1; i < j; i, j = i+1, j-1 {
				req.val[i], req.val[j] = req.val[j], req.val[i]
			}

			newList = append(req.val, e.list...)
		} else {
			newList = append(e.list, req.val...)
		}
		ks.dict[req.key] = entry{
			kind:      kindList,
			list:      newList,
			expiresAt: e.expiresAt,
		}
		serveBlockedOnKey(ks, req.key)
		req.reply <- pushReply{cnt: len(newList)}
		return
	}

	ks.dict[req.key] = entry{kind: kindList, list: append([]string(nil), req.val...)}
	serveBlockedOnKey(ks, req.key)
	req.reply <- pushReply{cnt: len(req.val)}
}

func (d *db) push(key string, val []string, where listWhere) (int, error) {
	reply := make(chan pushReply, 1)
	d.reqs <- pushRequest{key: key, val: val, reply: reply, where: where}
	r := <-reply
	if r.wrongType {
		return 0, errWrongType
	}
	return r.cnt, nil
}

// --- LRANGE ---

type lRangeReply struct {
	elements  []string
	wrongType bool
}

type lRangeRequest struct {
	key   string
	start int64
	end   int64
	reply chan lRangeReply
}

func (req lRangeRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		req.reply <- lRangeReply{elements: []string{}}
		return
	}

	if e.kind != kindList {
		req.reply <- lRangeReply{wrongType: true}
		return
	}

	from, to, empty := normalizeListRange(req.start, req.end, len(e.list))
	if empty {
		req.reply <- lRangeReply{elements: []string{}}
		return
	}

	req.reply <- lRangeReply{elements: e.list[from : to+1]}
}

func (d *db) lRange(key string, start int64, end int64) ([]string, error) {
	reply := make(chan lRangeReply, 1)
	d.reqs <- lRangeRequest{key: key, start: start, end: end, reply: reply}
	r := <-reply
	if r.wrongType {
		return nil, errWrongType
	}

	return r.elements, nil
}

// --- LLEN ---

type lLenReply struct {
	cnt       int
	wrongType bool
}

type lLenRequest struct {
	key   string
	reply chan lLenReply
}

func (req lLenRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		req.reply <- lLenReply{cnt: 0}
		return
	}

	if e.kind != kindList {
		req.reply <- lLenReply{wrongType: true}
		return
	}

	req.reply <- lLenReply{cnt: len(e.list)}
}

func (d *db) lLen(key string) (int, error) {
	reply := make(chan lLenReply, 1)
	d.reqs <- lLenRequest{key: key, reply: reply}
	r := <-reply
	if r.wrongType {
		return 0, errWrongType
	}

	return r.cnt, nil
}

// --- LPOP ---

type lPopReply struct {
	elements  []string
	ok        bool
	wrongType bool
}

type lPopRequest struct {
	key   string
	count int
	reply chan lPopReply
}

func (req lPopRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		req.reply <- lPopReply{}
		return
	}

	if e.kind != kindList {
		req.reply <- lPopReply{wrongType: true}
		return
	}

	n := req.count
	if n > len(e.list) {
		n = len(e.list)
	}
	elements := append([]string(nil), e.list[:n]...)
	e.list = e.list[n:]
	if len(e.list) == 0 {
		delete(ks.dict, req.key)
	} else {
		ks.dict[req.key] = e
	}

	req.reply <- lPopReply{elements: elements, ok: true}
}

func (d *db) lPop(key string, count int) ([]string, bool, error) {
	reply := make(chan lPopReply, 1)
	d.reqs <- lPopRequest{key: key, count: count, reply: reply}
	r := <-reply
	if r.wrongType {
		return nil, false, errWrongType
	}
	if !r.ok {
		return nil, false, nil
	}
	return r.elements, true, nil
}

// --- BLPOP ---

type blPopReply struct {
	elements  []string
	wrongType bool
	waiter    *blPopWaiter
}

type blPopRequest struct {
	keys  []string
	reply chan blPopReply
}

func (req blPopRequest) apply(ks *keyspaceState) {
	for _, key := range req.keys {
		e, ok := lookupKey(ks.dict, key)
		if !ok {
			continue
		}
		if e.kind != kindList {
			req.reply <- blPopReply{wrongType: true}
			return
		}
		if len(e.list) == 0 {
			continue
		}
		elem, popped := popListHead(ks.dict, key)
		if popped {
			req.reply <- blPopReply{elements: []string{key, elem}}
			return
		}
	}

	w := &blPopWaiter{
		keys: append([]string(nil), req.keys...),
		done: make(chan blPopWaitResult, 1),
	}
	for _, key := range req.keys {
		ks.blockers[key] = append(ks.blockers[key], w)
	}
	req.reply <- blPopReply{waiter: w}
}

type blPopCancelRequest struct {
	waiter *blPopWaiter
	done   chan struct{}
}

func (req blPopCancelRequest) apply(ks *keyspaceState) {
	req.waiter.cancelled = true
	removeBlPopWaiter(ks.blockers, req.waiter)
	req.done <- struct{}{}
}

func (d *db) blPop(keys []string, timeoutSec float64) ([]string, bool, error) {
	reply := make(chan blPopReply, 1)
	d.reqs <- blPopRequest{keys: keys, reply: reply}
	r := <-reply
	if r.wrongType {
		return nil, false, errWrongType
	}
	if r.elements != nil {
		return r.elements, false, nil
	}

	w := r.waiter
	if timeoutSec == 0 {
		res := <-w.done
		return res.elements, false, nil
	}

	timer := time.NewTimer(time.Duration(timeoutSec * float64(time.Second)))
	defer timer.Stop()

	select {
	case res := <-w.done:
		return res.elements, false, nil
	case <-timer.C:
		select {
		case res := <-w.done:
			return res.elements, false, nil
		default:
		}
		cancel := make(chan struct{}, 1)
		d.reqs <- blPopCancelRequest{waiter: w, done: cancel}
		<-cancel
		return nil, true, nil
	}
}

// --- INCR ---

type incrReply struct {
	val       int64
	wrongType bool
	notInt    bool
}

type incrRequest struct {
	key   string
	reply chan incrReply
}

func (req incrRequest) apply(ks *keyspaceState) {
	e, ok := lookupKey(ks.dict, req.key)
	if !ok {
		ks.dict[req.key] = entry{
			kind: kindString,
			str:  "1",
		}
		touchWatchedKey(ks, req.key)
		req.reply <- incrReply{val: 1}
		return
	}

	if e.kind != kindString {
		req.reply <- incrReply{wrongType: true}
		return
	}

	n, err := strconv.ParseInt(e.str, 10, 64)
	if err != nil || n == math.MaxInt64 {
		req.reply <- incrReply{notInt: true}
		return
	}

	n++
	e.str = strconv.FormatInt(n, 10)
	ks.dict[req.key] = e
	touchWatchedKey(ks, req.key)

	req.reply <- incrReply{val: n}
}

func (d *db) incr(key string) (int64, error) {
	reply := make(chan incrReply, 1)
	d.reqs <- incrRequest{key: key, reply: reply}
	r := <-reply
	if r.wrongType {
		return 0, errWrongType
	}
	if r.notInt {
		return 0, errNotInteger
	}

	return r.val, nil
}

// --- WATCH ---

type watchKeysRequest struct {
	client *client
	keys   []string
	reply  chan struct{}
}

func (req watchKeysRequest) apply(ks *keyspaceState) {
	for _, key := range req.keys {
		addWatcher(ks, key, req.client)
	}
	req.reply <- struct{}{}
}

func (d *db) watchKeys(c *client, keys []string) {
	reply := make(chan struct{}, 1)
	d.reqs <- watchKeysRequest{client: c, keys: keys, reply: reply}
	<-reply
}

type unwatchAllRequest struct {
	client *client
	keys   []string
	reply  chan struct{}
}

func (req unwatchAllRequest) apply(ks *keyspaceState) {
	for _, key := range req.keys {
		removeWatcher(ks, key, req.client)
	}
	req.reply <- struct{}{}
}

func (d *db) unwatchAll(c *client) {
	if len(c.watchKeys) == 0 {
		return
	}
	keys := append([]string(nil), c.watchKeys...)
	reply := make(chan struct{}, 1)
	d.reqs <- unwatchAllRequest{client: c, keys: keys, reply: reply}
	<-reply
}
