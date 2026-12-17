package main

import "errors"

func multiCommand(c *client, argv [][]byte) error {
	if c.inMulti {
		return errors.New("MULTI calls can not be nested")
	}

	c.inMulti = true
	c.addReply(shared.ok)
	return nil
}
