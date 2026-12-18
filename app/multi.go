package main

import (
	"errors"
	"slices"
)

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
	if len(c.watchKeys) > 0 {
		c.db.unwatchAll(c)
		c.watchKeys = nil
	}
	initClientMultiState(c)
	c.clearTransactionFlags()
}

// flagTransaction marks the transaction aborted while queueing (Redis flagTransaction).
func flagTransaction(c *client) {
	if c.loadFlags()&clientMulti != 0 {
		c.orFlags(clientDirtyExec)
	}
}

func queueMultiCommand(c *client, argv [][]byte) {
	if c.loadFlags()&(clientDirtyCas|clientDirtyExec) != 0 {
		return
	}
	c.mstate.commands = append(c.mstate.commands, argv)
	c.addReply(shared.queued)
}

func multiCommand(c *client, argv [][]byte) error {
	if c.loadFlags()&clientMulti != 0 {
		return errors.New("MULTI calls can not be nested")
	}
	c.orFlags(clientMulti)
	c.addReply(shared.ok)
	return nil
}

func discardCommand(c *client, argv [][]byte) error {
	if c.loadFlags()&clientMulti == 0 {
		return errors.New("DISCARD without MULTI")
	}
	discardTransaction(c)
	c.addReply(shared.ok)
	return nil
}

func execCommand(c *client, argv [][]byte) error {
	flags := c.loadFlags()
	if flags&clientMulti == 0 {
		return errors.New("EXEC without MULTI")
	}

	if flags&(clientDirtyCas|clientDirtyExec) != 0 {
		if flags&clientDirtyExec != 0 {
			c.addReply(shared.execAbort)
		} else {
			c.addReply(shared.nullArray)
		}
		discardTransaction(c)
		return nil
	}

	queued := c.mstate.commands
	if len(queued) == 0 {
		c.addReplyList([]string{})
		discardTransaction(c)
		return nil
	}

	if len(c.watchKeys) > 0 {
		c.db.unwatchAll(c)
		c.watchKeys = nil
	}

	subReplies := make([][]byte, 0, len(queued))
	for _, subArgv := range queued {
		cmd, ok, errMsg := resolveCommand(subArgv)
		mark := len(c.reply)
		if !ok {
			if errMsg != "" {
				c.addReplyError(errMsg)
			}
		} else {
			runArgv(c, cmd, subArgv, false)
		}
		subReplies = append(subReplies, slices.Clone(c.reply[mark:]))
		c.reply = c.reply[:mark]
	}

	c.reply = appendRespArray(c.reply, subReplies)
	discardTransaction(c)
	return nil
}

func watchCommand(c *client, argv [][]byte) error {
	if c.loadFlags()&clientMulti != 0 {
		return errors.New("WATCH inside MULTI is not allowed")
	}
	var added []string
	for _, key := range argv[1:] {
		k := string(key)
		if slices.Contains(c.watchKeys, k) {
			continue
		}
		c.watchKeys = append(c.watchKeys, k)
		added = append(added, k)
	}
	if len(added) > 0 {
		c.db.watchKeys(c, added)
	}

	c.addReply(shared.ok)
	return nil
}

func unWatchCommand(c *client, argv [][]byte) error {
	if len(c.watchKeys) > 0 {
		c.db.unwatchAll(c)
		c.watchKeys = nil
	}
	c.clearDirtyCAS()
	c.addReply(shared.ok)
	return nil
}
