//go:build !darwin

package pep

import (
	"context"
	"sync/atomic"
)

func uplinkGateway(int, string) string { return "" }
func (c *Client) uplinkEvents(context.Context, *atomic.Pointer[uplinkObservation]) <-chan struct{} {
	return nil
}
