# API snmp-mqtt-gw

Сгенерировано `bash scripts/gen-docs.sh` из doc-комментариев в коде. Вручную не редактировать.

## `./internal/config`

```
package config // import "github.com/gogi0001/snmp-mqtt-gw/internal/config"

Package config читает JSON-конфигурацию шлюза.

Файл описывает подключение к MQTT-брокеру и список SNMP-устройств:

    {
        "debug": false,
        "mqtt": {"server": "tcp://localhost:1883", "base_topic": "snmp2mqtt"},
        "devices": [
            {"name": "dev1", "address": "192.168.0.10", "port": 161,
             "community": "public", "snmp_version": "2c",
             "snmp_timeout": 5, "poll_interval": 5000,
             "channels": [{"name": "temp", "oid": "1.3.6.1.4.1.1.0", "scale": 0.1}]}
        ]
    }

Загруженная конфигурация не изменяется: при SIGHUP создаётся новый
*Configuration, а работающие устройства сравниваются с ним по значению.

VARIABLES

var (
	ErrUnconfigured error = fmt.Errorf("unconfigured")
)
    ErrUnconfigured — общая причина ошибок чтения и разбора конфигурации.
    Все ошибки NewConfiguration оборачивают её, поэтому вызывающий код может
    проверять их через errors.Is вместо разбора текста.


FUNCTIONS

func NewConfiguration(_confName string) (conf *Configuration, err error)
    NewConfiguration читает и разбирает JSON-файл по пути _confName. Если файл
    недоступен или содержит невалидный JSON, возвращает ошибку, обёрнутую вокруг
    ErrUnconfigured. Семантическая проверка значений здесь не выполняется.


TYPES

type Configuration struct {
	Debug   bool                 `json:"debug"`   // включает уровень Debug в логах
	Mqtt    mqtt.Configuration   `json:"mqtt"`    // параметры подключения к брокеру
	Devices []snmp.Configuration `json:"devices"` // опрашиваемые SNMP-устройства
}
    Configuration — корень конфигурационного файла.

```

## `./internal/logging`

```
package logging // import "github.com/gogi0001/snmp-mqtt-gw/internal/logging"

Package logging настраивает slog так, чтобы journald получал по одной строке на
запись: уровень, сообщение и key=value атрибуты, без цвета и без многострочных
блоков. Вывод идёт в stderr — systemd забирает оба потока и сам добавляет unit,
PID и метку времени.

FUNCTIONS

func Setup(debug bool)
    Setup включает логирование в stderr. Уровень Debug включается флагом -debug
    или полем "debug": true в конфиге; отдельной секции логов в JSON нет,
    чтобы не усложнять конфигурацию.

```

## `./internal/message`

```
package message // import "github.com/gogi0001/snmp-mqtt-gw/internal/message"

Package message описывает единицу публикации, которую устройства передают в
MQTT-очередь.

TYPES

type Message struct {
	Topic string
	Msg   string
}
    Message — одна будущая публикация MQTT.

    Topic — суффикс, который обработчик очереди добавляет к base_topic из
    конфига: "<device>" для телеметрии и "<device>/error" для ошибок опроса.
    Msg — уже сериализованный JSON, отправляется в брокер как есть.

```

## `./internal/mqtt`

```
package mqtt // import "github.com/gogi0001/snmp-mqtt-gw/internal/mqtt"

Package mqtt публикует сообщения из очереди в MQTT-брокер.

Commander создаёт клиента paho с авто-реконнектом и хранит признак подключения;
MessagesQueueHandler разбирает внутреннюю очередь и отправляет сообщения в топик
"<base_topic>/<topic сообщения>" с QoS 0.

TYPES

type Commander struct {
	MqttClient mqtt.Client // клиент paho
	BaseTopic  string      // префикс топиков из конфига

	// Has unexported fields.
}
    Commander — подключение к брокеру и состояние готовности.

    Ready читается горутиной обработчика очереди и пишется колбэками paho (в том
    числе при авто-реконнекте), поэтому хранится в atomic, а не в bool.

func NewCommander(ctx context.Context, _conf *Configuration) (_commander *Commander, err error)
    NewCommander подключается к брокеру и возвращает готовый Commander. Ошибку
    возвращает, если ctx уже отменён или брокер недоступен; после успешного
    подключения переподключением занимается paho (AutoReconnect).

    Командер создаётся до client.Connect(): колбэк OnConnect вызывается прямо из
    Connect() и должен менять уже существующий объект, а не nil.

func (_comm *Commander) Close()
    Close отключает MQTT клиент, если соединение было установлено. Безопасен для
    командера без клиента (например, при ошибке подключения).

func (_comm *Commander) IsReady() bool
    IsReady сообщает, есть ли активное соединение с брокером.

func (_comm *Commander) MessagesQueueHandler(ctx context.Context, msgQueue chan *message.Message)
    MessagesQueueHandler разбирает очередь и публикует сообщения в брокер.
    Работает до отмены ctx.

    Если соединения нет, сообщение отбрасывается с предупреждением: очередь не
    копит телеметрию на время простоя, иначе после реконнекта в брокер ушёл бы
    устаревший срез. Публикация идёт с QoS 0; отдельная горутина ждёт токен
    только ради записи в лог и не задерживает обработку следующих сообщений.

type Configuration struct {
	Server    string `json:"server"`     // адрес брокера, например tcp://localhost:1883
	User      string `json:"user"`       // логин, если требуется
	Password  string `json:"password"`   // пароль, в логи не попадает
	BaseTopic string `json:"base_topic"` // префикс всех топиков
	ClientID  string `json:"client_id"`  // MQTT client id
	Ca        string `json:"ca"`
	Key       string `json:"key"`
	Cert      string `json:"cert"`
	KeepAlive int    `json:"keep_alive"`
	Version   int    `json:"version"`
}
    Configuration — секция "mqtt" конфигурационного файла.

    Поля Ca, Key, Cert, KeepAlive и Version разбираются, но пока не применяются
    к клиенту: TLS к брокеру не настраивается, keepalive остаётся дефолтным.

```

## `./internal/server`

```
package server // import "github.com/gogi0001/snmp-mqtt-gw/internal/server"

Package server — точка сборки демона: читает конфигурацию, поднимает MQTT-клиент
и по одному обработчику на каждое SNMP-устройство.

Жизненный цикл: SIGINT/SIGTERM — штатная остановка (отмена контекстов, ожидание
горутин, отключение от брокера), SIGHUP — перечитывание конфига: удалённые
устройства останавливаются, новые запускаются, изменённые перезапускаются,
неизменные продолжают опрос без паузы.

CONSTANTS

const (
	MCORE_SMG_VER             string = "0.1.0" // версия в логе при старте
	MCORE_MQTT_CHANNEL_BUFFER int    = 10      // буфер очереди устройство → MQTT
	MCORE_SNMP_MAX_RETRIES    int    = 3       // ретраи Get() в gosnmp
)

FUNCTIONS

func Run() int
    Run — точка входа демона: разбирает флаги, включает логирование, поднимает
    менеджер и обрабатывает сигналы до остановки.

    Флаги: -config (путь к JSON, по умолчанию config.json) и -debug (уровень
    Debug в логах; то же самое можно включить полем "debug": true в конфиге).

    Коды возврата: 0 — штатная остановка по SIGINT/SIGTERM, 1 — не удалось
    создать MQTT-клиент, 6 — конфигурация не прочитана (EXIT_NOTCONFIGURED).

```

## `./internal/snmp`

```
package snmp // import "github.com/gogi0001/snmp-mqtt-gw/internal/snmp"

Package snmp опрашивает SNMP-устройства и отдаёт результат в очередь MQTT.

Один Device — одно устройство из секции "devices" конфига: адрес, community,
версия SNMP, интервал опроса и набор каналов (OID плюс коэффициент scale).
Device.Handler в цикле опрашивает все каналы одним Get-запросом и публикует JSON
вида {"<канал>": <значение>, ...} в топик "<device>".

TYPES

type Channel struct {
	Name  string
	Oid   string
	Scale float64
	// Variable — последний полученный PDU; в текущей реализации не заполняется,
	// оставлено для отладки и будущего использования.
	Variable *gosnmp.SnmpPDU
}
    Channel — один OID внутри устройства: имя для JSON-поля и коэффициент
    масштабирования, который применяется к числовым значениям.

type ChannelConfiguration struct {
	Name  string  `json:"name"`
	Oid   string  `json:"oid"`
	Scale float64 `json:"scale,omitempty"`
}
    ChannelConfiguration — канал в том виде, в котором он описан в JSON-конфиге.
    Scale опускается при сериализации, если равен нулю (значение не
    масштабируется).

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
    Configuration — устройство в том виде, в котором оно описано в JSON-конфиге.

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

	// Has unexported fields.
}
    Device — запущенный опрос одного SNMP-устройства.

    Ready означает, что сокет уже открыт: для SNMP поверх UDP Connect() не
    проверяет доступность агента, поэтому ошибки проявляются только на Get().
    sent и latency заполняются в колбэках gosnmp и служат для лога задержки.

func NewDevice(_conf *Configuration) (device *Device, err error)
    NewDevice собирает Device и готовый к работе *gosnmp.GoSNMP по конфигурации.
    Ошибок не возвращает и значения не проверяет: неизвестная snmp_version
    превращается в zero value gosnmp.Version1.

func (_device *Device) Connect() (err error)
    Connect открывает SNMP-сокет и помечает устройство готовым к опросу. Для UDP
    успешный Connect не означает, что агент отвечает, — это выяснится на первом
    Get(). Ошибка возвращается вызывающему, чтобы тот решил, когда повторять
    попытку.

func (_device *Device) GetChannelByOid(_oid string) (channel *Channel, err error)
    GetChannelByOid находит канал по OID. Принимает OID как с ведущей точкой
    (так их отдаёт gosnmp в PDU.Name), так и без неё (так они пишутся в
    конфиге). Возвращает копию канала: изменение полей результата не влияет на
    устройство.

func (_device *Device) Handler(ctx context.Context, msgQueue chan *message.Message)
    Handler — основной цикл опроса устройства; работает до отмены ctx.

    Одна итерация:
     1. если сокет закрыт — Connect(), при ошибке пауза PollInterval и повтор;
     2. Get() по всем каналам одним запросом;
     3. при ошибке Get — публикация {"error": "..."} в топик "<device>/error";
     4. успешный ответ превращается в JSON (buildPayload) и уходит в очередь в
        топик "<device>";
     5. пауза PollInterval перед следующим опросом.

    Первая ошибка каждого вида пишется в лог как Warn, повторные — как Debug,
    чтобы недоступное устройство не заливало журнал на каждом опросе. При отмене
    ctx соединение закрывается и горутина завершается.

```

## `./server`

```
Command server — бинарник демона snmp-mqtt-gw.

Вся логика в internal/server: main только запускает Run() и возвращает его код
выхода (см. документацию Run).
```

## `./testing/erdv1`

```
Command erdv1 — ручная диагностика SNMP-агента: один Get() по нескольким OID с
выводом типа и значения. Адрес, community и список OID зашиты в код, поэтому
бинарник не для продакшена, а для разовой проверки устройства:

    go run ./testing/erdv1
```
