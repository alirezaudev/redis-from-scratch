package main

func typeCommand(c *client, argv [][]byte) error {
	name := c.db.typeOf(string(argv[1]))
	c.reply = appendSimpleString(c.reply, []byte(name))
	return nil
}
