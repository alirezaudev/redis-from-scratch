package main

func rPushCommand(c *client, argv [][]byte) error {
	elems := bulkArgsToStrings(argv, 2)

	n, err := c.db.rPush(string(argv[1]), elems)
	if err != nil {
		return err
	}
	c.addReplyInt(int64(n))
	return nil
}
