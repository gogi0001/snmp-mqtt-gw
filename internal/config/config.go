package config

import (
	"encoding/json"
	"fmt"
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
	// os.ReadFile закрывает дескриптор сам: прежний os.Open без Close()
	// терял по одному fd на каждый SIGHUP.
	data, err := os.ReadFile(_confName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "can't open config file %s: %s\n", _confName, err)
		return nil, fmt.Errorf("%w: %v", ErrUnconfigured, err)
	}

	conf = &Configuration{}
	if err = json.Unmarshal(data, conf); err != nil {
		fmt.Fprintf(os.Stderr, "cannot parse config file %s: %s\n", _confName, err)
		return nil, fmt.Errorf("%w: %v", ErrUnconfigured, err)
	}
	return conf, nil
}
