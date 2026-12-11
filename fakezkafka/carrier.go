package fakezkafka

type kMsgCarrier struct {
	msg *message
}

func (c *kMsgCarrier) Get(key string) string {
	return c.msg.headers[key]
}

func (c *kMsgCarrier) Keys() []string {
	keys := make([]string, 0, len(c.msg.headers))
	for k := range c.msg.headers {
		keys = append(keys, k)
	}

	return keys
}

func (c *kMsgCarrier) Set(key, val string) {
	c.msg.headers[key] = val
}
