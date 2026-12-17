package main

import (
	"errors"
	"fmt"
	"net"
)

func runServer(addr string) error {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("binding to %s: %w", addr, err)
	}
	defer l.Close()

	database := newDB()

	for {
		conn, err := l.Accept()
		if err != nil {
			return fmt.Errorf("accepting connection: %w", err)
		}
		go newClient(conn, database).serve()
	}
}

type handler interface {
	serveCommand(c *client, argv [][]byte) error
}

type handlerFunc func(c *client, argv [][]byte) error

func (f handlerFunc) serveCommand(c *client, argv [][]byte) error {
	return f(c, argv)
}

type command struct {
	name string
	// arity: if positive, exact len(argv); if negative, at least |arity|.
	arity int
	h     handler
}

var commandTable = map[string]command{
	"PING":   {name: "ping", arity: -1, h: handlerFunc(pingCommand)},
	"ECHO":   {name: "echo", arity: 2, h: handlerFunc(echoCommand)},
	"SET":    {name: "set", arity: -3, h: handlerFunc(setCommand)},
	"GET":    {name: "get", arity: 2, h: handlerFunc(getCommand)},
	"RPUSH":  {name: "rpush", arity: -3, h: handlerFunc(rPushCommand)},
	"LPUSH":  {name: "lpush", arity: -3, h: handlerFunc(lPushCommand)},
	"LRANGE": {name: "lrange", arity: 4, h: handlerFunc(lRangeCommand)},
	"LLEN":   {name: "llen", arity: 2, h: handlerFunc(lLenCommand)},
	"LPOP":   {name: "lpop", arity: -2, h: handlerFunc(lPopCommand)},
	"BLPOP":  {name: "blpop", arity: -3, h: handlerFunc(blPopCommand)},
	"INCR":   {name: "incr", arity: 2, h: handlerFunc(incrCommand)},
	"MULTI":  {name: "multi", arity: 1, h: handlerFunc(multiCommand)},
}

func processCommand(c *client, argv [][]byte) {
	if len(argv) == 0 {
		return
	}

	name := argv[0]
	buf, err := commandToUpper(name)
	if err != nil {
		c.addReplyError(err.Error())
		return
	}

	cmd, ok := commandTable[string(buf[:len(name)])]
	if !ok {
		c.addReplyError(fmt.Sprintf("ERR unknown command '%s'", name))
		return
	}

	if (cmd.arity > 0 && cmd.arity != len(argv)) || len(argv) < -cmd.arity {
		c.addReplyError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", cmd.name))
		return
	}

	if c.inMulti {
		c.cmdQueue = append(c.cmdQueue, argv)
		c.addReply(shared.queued)
		return
	}

	if err := cmd.h.serveCommand(c, argv); err != nil {
		if errors.Is(err, errWrongType) {
			c.addReplyError(err.Error())
		} else {
			c.addReplyError("ERR " + err.Error())
		}
	}
}

func commandToUpper(name []byte) ([32]byte, error) {
	var buf [32]byte
	if len(name) > len(buf) {
		return buf, fmt.Errorf("ERR unknown command '%s'", name)
	}

	for i, b := range name {
		if 'a' <= b && b <= 'z' {
			b -= 'a' - 'A'
		}
		buf[i] = b
	}
	return buf, nil
}

func pingCommand(c *client, argv [][]byte) error {
	if len(argv) > 2 {
		return fmt.Errorf("wrong number of arguments for 'ping' command")
	}

	if len(argv) == 2 {
		c.addReplyBulk(argv[1])
		return nil
	}

	c.addReply(shared.pong)
	return nil
}

func echoCommand(c *client, argv [][]byte) error {
	c.addReplyBulk(argv[1])
	return nil
}
