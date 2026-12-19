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

const (
	cmdNoMulti          uint16 = 1 << 0 // CMD_NO_MULTI
	cmdImmediateInMulti uint16 = 1 << 1 // bypass queueMultiCommand (MULTI/EXEC/DISCARD)
)

type command struct {
	name string
	// arity: if positive, exact len(argv); if negative, at least |arity|.
	arity int
	h     handler
	flags uint16
}

var (
	hMulti   handler = handlerFunc(multiCommand)
	hDiscard handler = handlerFunc(discardCommand)
	hPing    handler = handlerFunc(pingCommand)
	hEcho    handler = handlerFunc(echoCommand)
	hSet     handler = handlerFunc(setCommand)
	hGet     handler = handlerFunc(getCommand)
	hRPush   handler = handlerFunc(rPushCommand)
	hLPush   handler = handlerFunc(lPushCommand)
	hLRange  handler = handlerFunc(lRangeCommand)
	hLLen    handler = handlerFunc(lLenCommand)
	hLPop    handler = handlerFunc(lPopCommand)
	hBLPop   handler = handlerFunc(blPopCommand)
	hIncr    handler = handlerFunc(incrCommand)
	hExec    handler = handlerFunc(execCommand)
	hWatch   handler = handlerFunc(watchCommand)
	hUnWatch handler = handlerFunc(unWatchCommand)
	hType    handler = handlerFunc(typeCommand)
	hXAdd    handler = handlerFunc(xAddCommand)
	hXRange  handler = handlerFunc(xRangeCommand)
	hXRead   handler = handlerFunc(xReadCommand)
)

var commandTable map[string]command

func init() {
	commandTable = map[string]command{
		"PING":    {name: "ping", arity: -1, h: hPing},
		"ECHO":    {name: "echo", arity: 2, h: hEcho},
		"SET":     {name: "set", arity: -3, h: hSet},
		"GET":     {name: "get", arity: 2, h: hGet},
		"RPUSH":   {name: "rpush", arity: -3, h: hRPush},
		"LPUSH":   {name: "lpush", arity: -3, h: hLPush},
		"LRANGE":  {name: "lrange", arity: 4, h: hLRange},
		"LLEN":    {name: "llen", arity: 2, h: hLLen},
		"LPOP":    {name: "lpop", arity: -2, h: hLPop},
		"BLPOP":   {name: "blpop", arity: -3, h: hBLPop, flags: cmdNoMulti},
		"INCR":    {name: "incr", arity: 2, h: hIncr},
		"MULTI":   {name: "multi", arity: 1, h: hMulti, flags: cmdImmediateInMulti},
		"DISCARD": {name: "discard", arity: 1, h: hDiscard, flags: cmdImmediateInMulti},
		"EXEC":    {name: "exec", arity: 1, h: hExec, flags: cmdImmediateInMulti},
		"WATCH":   {name: "watch", arity: -2, h: hWatch, flags: cmdImmediateInMulti},
		"UNWATCH": {name: "unwatch", arity: 1, h: hUnWatch},
		"TYPE":    {name: "type", arity: 2, h: hType},
		"XADD":    {name: "xadd", arity: -4, h: hXAdd},
		"XRANGE":  {name: "xrange", arity: 4, h: hXRange},
		"XREAD":   {name: "xread", arity: -4, h: hXRead},
	}
}

func mustRunImmediatelyInMulti(cmd command) bool {
	return cmd.flags&cmdImmediateInMulti != 0

}

func shouldQueueInMulti(c *client, cmd command) bool {
	return c.loadFlags()&clientMulti != 0 && !mustRunImmediatelyInMulti(cmd)
}

func processCommand(c *client, argv [][]byte) {
	if len(argv) == 0 {
		return
	}

	cmd, ok, errMsg := resolveCommand(argv)
	if !ok {
		if errMsg != "" {
			c.addReplyError(errMsg)
		}
		return
	}

	flags := c.loadFlags()
	if flags&clientMulti != 0 && cmd.flags&cmdNoMulti != 0 {
		c.addReplyError("ERR Command not allowed inside a transaction")
		return
	}

	if shouldQueueInMulti(c, cmd) {
		queueMultiCommand(c, argv)
		return
	}

	runArgv(c, cmd, argv, flags&clientMulti != 0)
}

func resolveCommand(argv [][]byte) (command, bool, string) {
	if len(argv) == 0 {
		return command{}, false, ""
	}

	name := argv[0]
	buf, err := commandToUpper(name)
	if err != nil {
		return command{}, false, err.Error()
	}

	cmd, ok := commandTable[string(buf[:len(name)])]
	if !ok {
		return command{}, false, fmt.Sprintf("ERR unknown command '%s'", name)
	}

	if (cmd.arity > 0 && cmd.arity != len(argv)) || len(argv) < -cmd.arity {
		return command{}, false, fmt.Sprintf("ERR wrong number of arguments for '%s' command", cmd.name)
	}

	return cmd, true, ""
}

// runArgv is Redis call() for a single command — never queues in MULTI (EXEC replay uses this).
func runArgv(c *client, cmd command, argv [][]byte, flagDirtyOnErr bool) {
	if err := cmd.h.serveCommand(c, argv); err != nil {
		if flagDirtyOnErr {
			flagTransaction(c)
		}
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
