package db

import (
	"context"
	"errors"
	"net"
	"time"
)

// ErrUnconfirmed is a write whose outcome is not known: it was sent and not
// answered, or the database said it could not tell. It is not a failure, and not
// an invitation to send it again. Its SQLState is 08007,
// transaction_resolution_unknown.
var ErrUnconfirmed = errors.New("db: the write may or may not have happened")

const unknownState = "08007"

type unconfirmed struct{ err error }

func (u unconfirmed) Error() string        { return ErrUnconfirmed.Error() + ": " + u.err.Error() }
func (u unconfirmed) Unwrap() error        { return u.err }
func (u unconfirmed) Is(target error) bool { return target == ErrUnconfirmed }
func (u unconfirmed) SQLState() string     { return unknownState }

// unsent is a connection that was never made, so nothing was sent on it.
type unsent struct{ err error }

func (u unsent) Error() string { return u.err.Error() }
func (u unsent) Unwrap() error { return u.err }

// dialer marks every failure to connect through dial, or through the network
// when dial is nil, as unsent.
func dialer(dial func(ctx context.Context, network, addr string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	if dial == nil {
		// zap-proto.io/http's own dial limit.
		dial = (&net.Dialer{Timeout: 10 * time.Second}).DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, unsent{err}
		}
		return c, nil
	}
}

// sent reports whether a statement that failed with err may have reached the
// server.
func sent(err error) bool {
	var never unsent
	return !errors.As(err, &never)
}

// refused is the error of a write the server answered with status and err. A
// server error that names no SQLSTATE does not say the write was not made.
func refused(status uint32, err error) error {
	var reply *replyError
	if errors.As(err, &reply) && (reply.state == unknownState || reply.state == "" && status >= 500) {
		return unconfirmed{err}
	}
	return err
}
