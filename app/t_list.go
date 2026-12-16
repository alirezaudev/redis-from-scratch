package main

import "errors"

func rPushCommand(c *client, argv [][]byte) error {
	elems := bulkArgsToStrings(argv, 2)

	n, err := c.db.push(string(argv[1]), elems, listTail)
	if err != nil {
		return err
	}
	c.addReplyInt(int64(n))
	return nil
}

func lPushCommand(c *client, argv [][]byte) error {
	elems := bulkArgsToStrings(argv, 2)

	n, err := c.db.push(string(argv[1]), elems, listHead)
	if err != nil {
		return err
	}
	c.addReplyInt(int64(n))
	return nil
}

func lLenCommand(c *client, argv [][]byte) error {
	n, err := c.db.lLen(string(argv[1]))
	if err != nil {
		return err
	}
	c.addReplyInt(int64(n))
	return nil
}

func lPopCommand(c *client, argv [][]byte) error {
	count := int64(1)
	hasCount := false
	if len(argv) >= 3 {
		var ok bool
		count, ok = parseInt(argv[2])
		if !ok {
			return errors.New("value is not an integer or out of range")
		}
		if count <= 0 {
			return errors.New("value is out of range, must be positive")
		}
		hasCount = true
	}
	elements, ok, err := c.db.lPop(string(argv[1]), int(count))
	if err != nil {
		return err
	}
	if !ok {
		if hasCount {
			c.addReplyNullArray()
		} else {
			c.addReplyNull()
		}
		return nil
	}
	if !hasCount {
		c.addReplyBulk([]byte(elements[0]))
		return nil
	}
	c.addReplyList(elements)
	return nil
}

func blPopCommand(c *client, argv [][]byte) error {
	keys := make([]string, len(argv)-2)
	for i, v := range argv[1 : len(argv)-1] {
		keys[i] = string(v)
	}

	timeoutSec, ok := parseInt(argv[len(argv)-1])
	if !ok || timeoutSec < 0 {
		return errors.New("value is not an integer or out of range")
	}

	elements, timedOut, err := c.db.blPop(keys, timeoutSec)
	if err != nil {
		return err
	}

	if timedOut {
		c.addReplyNullArray()
		return nil
	}

	c.addReplyList(elements)

	return nil
}

func lRangeCommand(c *client, argv [][]byte) error {
	key := string(argv[1])
	start, sOk := parseInt(argv[2])
	end, eOk := parseInt(argv[3])
	if !(sOk && eOk) {
		return errors.New("invalid range")
	}

	elements, err := c.db.lRange(key, start, end)
	if err != nil {
		return err
	}

	c.addReplyList(elements)
	return nil
}
