package main

import "sync/atomic"

func (c *client) loadFlags() uint32 {
	return atomic.LoadUint32(&c.flags)
}

func (c *client) orFlags(mask uint32) {
	atomic.OrUint32(&c.flags, mask)
}

func (c *client) markDirtyCAS() {
	atomic.OrUint32(&c.flags, clientDirtyCas)
}

func (c *client) clearDirtyCAS() {
	atomic.AndUint32(&c.flags, ^clientDirtyCas)
}

func (c *client) clearTransactionFlags() {
	for {
		old := atomic.LoadUint32(&c.flags)
		newFlags := old &^ (clientMulti | clientDirtyCas | clientDirtyExec)
		if atomic.CompareAndSwapUint32(&c.flags, old, newFlags) {
			return
		}
	}
}
