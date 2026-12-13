// Package snmp опрашивает SNMP-устройства и отдаёт результат в очередь MQTT.
//
// Один Device — одно устройство из секции "devices" конфига: адрес, community,
// версия SNMP, интервал опроса и набор каналов (OID плюс коэффициент scale).
// Device.Handler в цикле опрашивает все каналы одним Get-запросом и публикует
// JSON вида {"<канал>": <значение>, ...} в топик "<device>".
package snmp

import (
	"log/slog"
	"time"

	"github.com/gosnmp/gosnmp"
)

// Channel — один OID внутри устройства: имя для JSON-поля и коэффициент
// масштабирования, который применяется к числовым значениям.
type Channel struct {
	Name  string
	Oid   string
	Scale float64
	// Variable — последний полученный PDU; в текущей реализации не заполняется,
	// оставлено для отладки и будущего использования.
	Variable *gosnmp.SnmpPDU
}

// Device — запущенный опрос одного SNMP-устройства.
//
// Ready означает, что сокет уже открыт: для SNMP поверх UDP Connect() не
// проверяет доступность агента, поэтому ошибки проявляются только на Get().
// sent и latency заполняются в колбэках gosnmp и служат для лога задержки.
type Device struct {
	Name         string
	Address      string
	Port         int
	Community    string
	SnmpVersion  string
	SnmpTimeout  int // таймаут одного Get-запроса, в секундах
	PollInterval int // пауза между опросами, в миллисекундах
	Channels     []Channel
	Server       *gosnmp.GoSNMP
	Ready        bool
	sent         time.Time
	latency      time.Duration
}

// ChannelConfiguration — канал в том виде, в котором он описан в JSON-конфиге.
// Scale опускается при сериализации, если равен нулю (значение не масштабируется).
type ChannelConfiguration struct {
	Name  string  `json:"name"`
	Oid   string  `json:"oid"`
	Scale float64 `json:"scale,omitempty"`
}

// Configuration — устройство в том виде, в котором оно описано в JSON-конфиге.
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

// NewDevice собирает Device и готовый к работе *gosnmp.GoSNMP по конфигурации.
// Ошибок не возвращает и значения не проверяет: неизвестная snmp_version
// превращается в zero value gosnmp.Version1.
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

	// Ключи — значения поля snmp_version в конфиге.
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
		Retries:   3, // совпадает с MCORE_SNMP_MAX_RETRIES в пакете server
		Logger:    gosnmp.NewLogger(nil),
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
