package main

import (
	"errors"
	"time"
)

// errWrongType matches Redis shared.wrongtypeerr (no "ERR " prefix).
var errWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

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
)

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
	expiresAt time.Time
}

type request interface {
	apply(dict map[string]entry)
}

func newDB() *db {
	dict := map[string]entry{}
	d := &db{reqs: make(chan request)}
	go d.loop(dict)
	return d
}

func (d *db) loop(dict map[string]entry) {
	for req := range d.reqs {
		req.apply(dict)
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

func (req setRequest) apply(dict map[string]entry) {
	dict[req.key] = entry{
		kind:      kindString,
		str:       req.val,
		expiresAt: req.expiresAt,
	}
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

func (req getRequest) apply(dict map[string]entry) {
	e, ok := lookupKey(dict, req.key)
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

func (req pushRequest) apply(dict map[string]entry) {
	e, ok := lookupKey(dict, req.key)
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
		dict[req.key] = entry{
			kind:      kindList,
			list:      newList,
			expiresAt: e.expiresAt,
		}
		req.reply <- pushReply{cnt: len(newList)}
		return
	}

	dict[req.key] = entry{kind: kindList, list: append([]string(nil), req.val...)}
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

func (req lRangeRequest) apply(dict map[string]entry) {
	e, ok := lookupKey(dict, req.key)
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

func (req lLenRequest) apply(dict map[string]entry) {
	e, ok := lookupKey(dict, req.key)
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

func (req lPopRequest) apply(dict map[string]entry) {
	e, ok := lookupKey(dict, req.key)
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
		delete(dict, req.key)
	} else {
		dict[req.key] = e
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
