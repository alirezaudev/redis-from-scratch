package main

import "errors"

func rPushCommand(c *client, argv [][]byte) error {
	elems := bulkArgsToStrings(argv, 2)

	n, err := c.db.rPush(string(argv[1]), elems)
	if err != nil {
		return err
	}
	c.addReplyInt(int64(n))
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
