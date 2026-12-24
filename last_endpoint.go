package zmq4

func (sb *socketBase) lastEndpoint() string {
	sb.listenersMu.Lock()
	defer sb.listenersMu.Unlock()
	return sb.boundTo
}

// LastEndpoint returns the endpoint of the last successful Bind, or "" if there
// was none. It is what ZMQ_LAST_ENDPOINT is in libzmq for Bind; Connect does not
// change it, and Close does not clear it.
//
// Over tcp it holds the address the listener really got: the port in place of
// "*" or 0, and an IP address in place of a host name. Binding to "*" gives an
// unspecified address, such as "tcp://[::]:41234", which is not one to hand to
// another machine. Over ipc and inproc it is the endpoint as given to Bind.
func (s *DEALER) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *PAIR) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *PUB) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *PULL) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *PUSH) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *REP) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *REQ) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *ROUTER) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *SUB) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *XPUB) LastEndpoint() string { return s.base.lastEndpoint() }

// LastEndpoint returns the endpoint of the last successful Bind; see
// [DEALER.LastEndpoint].
func (s *XSUB) LastEndpoint() string { return s.base.lastEndpoint() }
