package main

import "errors"

func rPushCommand(c *client, argv [][]byte) error {
	elems := bulkArgsToStrings(argv, 2)

	n, err := c.db.push(string(argv[1]), elems, -1)
	if err != nil {
		return err
	}
	c.addReplyInt(int64(n))
	return nil
}

func lPushCommand(c *client, argv [][]byte) error {
	elems := bulkArgsToStrings(argv, 2)

	n, err := c.db.push(string(argv[1]), elems, 0)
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
	val, err := c.db.lPop(string(argv[1]))
	if errors.Is(err, errNotFound) {
		c.addReplyNull()
		return nil
	}
	if err != nil {
		return err
	}
	c.addReplyBulk([]byte(val))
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
