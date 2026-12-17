package main

import "errors"

const (
	clientMulti uint32 = 1 << iota
	clientDirtyCas
	clientDirtyExec
)

type multiState struct {
	commands [][][]byte
}

func initClientMultiState(c *client) {
	c.mstate.commands = nil
}

func discardTransaction(c *client) {
	initClientMultiState(c)
	c.flags &^= clientMulti | clientDirtyCas | clientDirtyExec
}

// flagTransaction marks the transaction aborted while queueing (Redis flagTransaction).
func flagTransaction(c *client) {
	if c.flags&clientMulti != 0 {
		c.flags |= clientDirtyExec
	}
}

func queueMultiCommand(c *client, argv [][]byte) {
	if c.flags&(clientDirtyCas|clientDirtyExec) != 0 {
		return
	}
	c.mstate.commands = append(c.mstate.commands, argv)
	c.addReply(shared.queued)
}

func multiCommand(c *client, argv [][]byte) error {
	if c.flags&clientMulti != 0 {
		return errors.New("MULTI calls can not be nested")
	}
	c.flags |= clientMulti
	c.addReply(shared.ok)
	return nil
}

func discardCommand(c *client, argv [][]byte) error {
	if c.flags&clientMulti == 0 {
		return errors.New("DISCARD without MULTI")
	}
	discardTransaction(c)
	c.addReply(shared.ok)
	return nil
}

func execCommand(c *client, argv [][]byte) error {
	if c.flags&clientMulti == 0 {
		return errors.New("EXEC without MULTI")
	}

	if len(c.mstate.commands) == 0 {
		c.addReplyList([]string{})
		discardTransaction(c)
		return nil
	}

	return errors.New("not implemented")
}
