// Compile-only stand-in for nats.go (module proxy unreachable in this sandbox). Never connects.
package nats

import "errors"

type Msg struct {
	Subject string
	Reply   string
	Data    []byte
}
type Subscription struct{}
type Conn struct{}
type PubAck struct{ Duplicate bool }
type PubOpt interface{}
type JetStreamContext interface {
	Publish(subj string, data []byte, opts ...PubOpt) (*PubAck, error)
}

var errStub = errors.New("nats stub: not connected")

func Connect(url string, opts ...interface{}) (*Conn, error) { return nil, errStub }
func MsgId(id string) PubOpt                                   { return id }
func (c *Conn) JetStream(opts ...interface{}) (JetStreamContext, error) {
	return nil, errStub
}
func (c *Conn) QueueSubscribe(subj, queue string, cb func(*Msg)) (*Subscription, error) {
	return nil, errStub
}
func (c *Conn) Publish(subj string, data []byte) error { return errStub }
func (c *Conn) Drain() error                            { return errStub }
func (c *Conn) Close()                                  {}
func (c *Conn) Flush() error                            { return errStub }
const DefaultURL = "nats://127.0.0.1:4222"
