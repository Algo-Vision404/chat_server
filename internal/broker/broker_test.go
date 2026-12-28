package broker_test

import (
	"testing"

	"chatserver/internal/broker"
	"chatserver/internal/broker/brokertest"
)

func TestInProcessContract(t *testing.T) {
	brokertest.Run(t, func(t *testing.T) broker.Broker { return broker.NewInProcess() }, 0)
}
