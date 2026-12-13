// Package config читает JSON-конфигурацию шлюза.
//
// Файл описывает подключение к MQTT-брокеру и список SNMP-устройств:
//
//	{
//	    "debug": false,
//	    "mqtt": {"server": "tcp://localhost:1883", "base_topic": "snmp2mqtt"},
//	    "devices": [
//	        {"name": "dev1", "address": "192.168.0.10", "port": 161,
//	         "community": "public", "snmp_version": "2c",
//	         "snmp_timeout": 5, "poll_interval": 5000,
//	         "channels": [{"name": "temp", "oid": "1.3.6.1.4.1.1.0", "scale": 0.1}]}
//	    ]
//	}
//
// Загруженная конфигурация не изменяется: при SIGHUP создаётся новый
// *Configuration, а работающие устройства сравниваются с ним по значению.
package config

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/gogi0001/snmp-mqtt-gw/internal/mqtt"
	"github.com/gogi0001/snmp-mqtt-gw/internal/snmp"
)

// Configuration — корень конфигурационного файла.
type Configuration struct {
	Debug   bool                 `json:"debug"`   // включает уровень Debug в логах
	Mqtt    mqtt.Configuration   `json:"mqtt"`    // параметры подключения к брокеру
	Devices []snmp.Configuration `json:"devices"` // опрашиваемые SNMP-устройства
}

// ErrUnconfigured — общая причина ошибок чтения и разбора конфигурации.
// Все ошибки NewConfiguration оборачивают её, поэтому вызывающий код может
// проверять их через errors.Is вместо разбора текста.
var (
	ErrUnconfigured error = fmt.Errorf("unconfigured")
)

// NewConfiguration читает и разбирает JSON-файл по пути _confName.
// Если файл недоступен или содержит невалидный JSON, возвращает ошибку,
// обёрнутую вокруг ErrUnconfigured. Семантическая проверка значений здесь
// не выполняется.
func NewConfiguration(_confName string) (conf *Configuration, err error) {
	// os.ReadFile закрывает дескриптор сам: прежний os.Open без Close()
	// терял по одному fd на каждый SIGHUP.
	data, err := os.ReadFile(_confName)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %v", ErrUnconfigured, _confName, err)
	}

	conf = &Configuration{}
	if err = json.Unmarshal(data, conf); err != nil {
		return nil, fmt.Errorf("%w: parse %s: %v", ErrUnconfigured, _confName, err)
	}
	return conf, nil
}
