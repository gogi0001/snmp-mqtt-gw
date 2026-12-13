package snmp

import (
	"log/slog"
	"time"

	"github.com/gosnmp/gosnmp"
)

type Channel struct {
	Name     string
	Oid      string
	Scale    float64
	Variable *gosnmp.SnmpPDU
}

type Device struct {
	Name         string
	Address      string
	Port         int
	Community    string
	SnmpVersion  string
	SnmpTimeout  int
	PollInterval int
	Channels     []Channel
	Server       *gosnmp.GoSNMP
	Ready        bool
	sent         time.Time
	latency      time.Duration
}

type ChannelConfiguration struct {
	Name  string  `json:"name"`
	Oid   string  `json:"oid"`
	Scale float64 `json:"scale,omitempty"`
}

type Configuration struct {
	Name         string                 `json:"name"`
	Address      string                 `json:"address"`
	Port         int                    `json:"port"`
	Community    string                 `json:"community"`
	SnmpVersion  string                 `json:"snmp_version"`
	SnmpTimeout  int                    `json:"snmp_timeout"`
	PollInterval int                    `json:"poll_interval"`
	Channels     []ChannelConfiguration `json:"channels"`
}

func NewDevice(_conf *Configuration) (device *Device, err error) {
	device = &Device{
		Name:         _conf.Name,
		Address:      _conf.Address,
		Port:         _conf.Port,
		Community:    _conf.Community,
		SnmpVersion:  _conf.SnmpVersion,
		SnmpTimeout:  _conf.SnmpTimeout,
		PollInterval: _conf.PollInterval,
		Ready:        false,
	}
	for i, _chanConf := range _conf.Channels {
		channel := &Channel{
			Name:  _chanConf.Name,
			Oid:   _chanConf.Oid,
			Scale: _chanConf.Scale,
		}
		device.Channels = append(device.Channels, *channel)
		slog.Debug("channel configured",
			"device", device.Name,
			"index", i+1,
			"channel", channel.Name,
			"oid", channel.Oid,
			"scale", channel.Scale,
		)
	}

	version := map[string]gosnmp.SnmpVersion{
		"1":  gosnmp.Version1,
		"2c": gosnmp.Version2c,
		"3":  gosnmp.Version3,
	}

	device.Server = &gosnmp.GoSNMP{
		Target:    device.Address,
		Port:      uint16(device.Port),
		Community: device.Community,
		Version:   version[device.SnmpVersion],
		Timeout:   time.Duration(device.SnmpTimeout) * time.Second,
		Retries:   3,
		Logger:    gosnmp.NewLogger(nil),
		// MaxRepetitions: 10,
	}
	// device.Server.AppOpts = make(map[string]interface{})
	// device.Server.AppOpts["c"] = true
	device.Server.OnSent = func(gs *gosnmp.GoSNMP) {
		device.sent = time.Now()
	}
	device.Server.OnRecv = func(gs *gosnmp.GoSNMP) {
		device.latency = time.Since(device.sent)
	}

	return
}
