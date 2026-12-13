package config

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/gogi0001/snmp-mqtt-gw/internal/mqtt"
	"github.com/gogi0001/snmp-mqtt-gw/internal/snmp"
)

type Configuration struct {
	Debug   bool                 `json:"debug"`
	Mqtt    mqtt.Configuration   `json:"mqtt"`
	Devices []snmp.Configuration `json:"devices"`
}

var (
	ErrUnconfigured error = fmt.Errorf("unconfigured")
)

func NewConfiguration(_confName string) (conf *Configuration, err error) {
	var r io.Reader
	if r, err = os.Open(_confName); err != nil {
		fmt.Fprintf(os.Stderr, "can't open config file %s: %s", _confName, err)
		return nil, fmt.Errorf("unconfigured: %w", err)
	}
	conf = &Configuration{}
	if err = json.NewDecoder(r).Decode(conf); err != nil {
		fmt.Fprintf(os.Stderr, "cannot parse config file %s: %s", _confName, err)
		return nil, fmt.Errorf("unconfigured: %w", err)
	}
	return
}
