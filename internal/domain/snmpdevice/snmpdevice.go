package snmpdevice

import (
	"time"

	"github.com/gogi0001/snmp-mqtt-gw/internal/domain/channel"
	"github.com/gosnmp/gosnmp"
)

type SnmpDevice struct {
	Name         string
	Address      string
	Port         int
	Community    string
	SnmpVersion  string
	SnmpTimeout  int
	PollInterval int
	Channels     []channel.DeviceChannel
	Server       *gosnmp.GoSNMP
	Ready        bool
	sent         time.Time
	latency      time.Duration
}
