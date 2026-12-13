## K12 SNMP-MQTT Gateway

Шлюз между SNMP-устройствами и MQTT-брокером: периодически опрашивает заданные
OID и публикует значения в MQTT-топики. Работает как демон под systemd,
конфигурация перечитывается по `SIGHUP` без перезапуска.

### Как работает

```
SNMP-агент  <--Get()--  snmp.Device.Handler  --сообщение-->  очередь  -->  mqtt.Commander  -->  брокер
   (UDP/161)              (одна горутина                           (chan *message.Message)
                           на устройство)
```

- на каждое устройство из конфига — отдельная горутина со своим контекстом;
- все каналы устройства опрашиваются одним `Get()`-запросом раз в `poll_interval`;
- результат публикуется в топик `<base_topic>/<device>`, ошибки опроса — в `<base_topic>/<device>/error`;
- `SIGHUP` перечитывает конфиг: удалённые устройства останавливаются, новые
  запускаются, изменённые перезапускаются, неизменные продолжают опрос без паузы;
- `SIGINT`/`SIGTERM` — штатная остановка: отмена контекстов, ожидание горутин,
  отключение от брокера.

### Требования

- Go 1.21+ (для сборки);
- MQTT-брокер (проверялось с Mosquitto, `tcp://host:1883`);
- SNMP-агент с доступом по UDP/161, версии 1, 2c или 3.

### Сборка

```sh
go build -o snmp-mqtt-gw ./server          # локальная платформа
GOOS=linux GOARCH=amd64 go build -o snmp-mqtt-gw ./server   # для сервера
```

### Конфигурация

JSON-файл, путь задаётся флагом `-config` (по умолчанию `config.json`):

```json
{
    "debug": false,
    "mqtt": {
        "server": "tcp://localhost:1883",
        "user": "admin",
        "password": "secret",
        "base_topic": "snmp2mqtt",
        "client_id": "SNMP2MQTT_ID"
    },
    "devices": [
        {
            "name": "snr_erd",
            "address": "192.0.2.10",
            "port": 161,
            "community": "public",
            "snmp_version": "2c",
            "snmp_timeout": 5,
            "poll_interval": 5000,
            "channels": [
                {"name": "temp", "oid": "1.3.6.1.4.1.40418.2.4.4.2.2.0", "scale": 0.1},
                {"name": "uptime", "oid": "1.3.6.1.4.1.40418.2.4.4.2.4.0"}
            ]
        }
    ]
}
```

| Поле | Смысл |
| --- | --- |
| `debug` | уровень Debug в логах (то же, что флаг `-debug`) |
| `mqtt.server` | адрес брокера: `tcp://host:port`, `ssl://...` |
| `mqtt.base_topic` | префикс всех топиков |
| `mqtt.client_id` | MQTT client id |
| `mqtt.user`, `mqtt.password` | учётные данные брокера |
| `mqtt.ca`, `mqtt.key`, `mqtt.cert`, `mqtt.keep_alive`, `mqtt.version` | разбираются, но пока не применяются к клиенту |
| `devices[].name` | имя устройства и суффикс топика |
| `devices[].address`, `port`, `community` | параметры SNMP-агента |
| `devices[].snmp_version` | `1`, `2c` или `3` |
| `devices[].snmp_timeout` | таймаут одного запроса, секунды |
| `devices[].poll_interval` | пауза между опросами, миллисекунды |
| `devices[].channels[].name` | имя поля в JSON-сообщении |
| `devices[].channels[].oid` | OID для опроса |
| `devices[].channels[].scale` | множитель для чисел, `0`/пусто — без масштабирования |

Конфиг с паролем в репозиторий не коммитится: `config.json` и `server/config.json`
в `.gitignore`. Если пароль уже попадал в историю git — смените его.

### Запуск

```sh
./snmp-mqtt-gw -config config.json          # обычный режим
./snmp-mqtt-gw -config config.json -debug   # с отладочными логами
```

Коды возврата: `0` — штатная остановка, `1` — не удалось создать MQTT-клиент,
`6` — конфигурация не прочитана.

### Формат сообщений

Телеметрия (`<base_topic>/<device>`), числовые PDU без масштабирования идут как
целые, со `scale` — с двумя знаками после запятой:

```json
{"temp": 23.50, "uptime": 1842123}
```

Строковые PDU (`OctetString`) — строкой; JSON собирается через `encoding/json`,
поэтому кавычки и юникод в значениях не ломают сообщение:

```json
{"sysDescr": "ERD device \"v1.2\""}
```

Ошибка опроса (`<base_topic>/<device>/error`):

```json
{"error": "request timeout (after 3 retries)"}
```

### systemd

```ini
[Unit]
Description=SNMP to MQTT gateway
After=network-online.target
Wants=network-online.target

[Service]
Type=notify
ExecStart=/usr/local/bin/snmp-mqtt-gw -config /etc/snmp-mqtt-gw/config.json
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=5
User=snmpgw
Group=snmpgw

[Install]
WantedBy=multi-user.target
```

`Type=notify` работает за счёт `sd_notify` при старте; с `Type=simple` сервис
тоже запустится, просто systemd не будет ждать сигнала готовности.

```sh
systemctl enable --now snmp-mqtt-gw
systemctl reload snmp-mqtt-gw        # SIGHUP: перечитать конфиг
journalctl -u snmp-mqtt-gw -f        # логи
```

### Логи

Один `log/slog`-формат в stderr, по строке на запись — journald разбирает его
без настройки:

```
time=2026-01-01T10:00:00.000+03:00 level=INFO msg="device started" device=snr_erd address=192.0.2.10 port=161 channels=6 poll_interval_ms=5000
```

- Info — старт/стоп, подключение к брокеру, перезагрузка конфига;
- Warn — потеря связи с брокером, первый сбой опроса устройства;
- Error — ошибки конфигурации и публикации;
- Debug — успешные опросы, задержка SNMP, каналы (включается `-debug` или `"debug": true`).

### Тесты

```sh
go test ./...                 # весь набор
go test -race ./internal/...  # под race detector
go test ./internal/server -cover
```

Покрытие: `internal/config` и `internal/logging` 100%, `internal/server` ~54%,
`internal/snmp` ~58%, `internal/mqtt` ~38%. Тесты не требуют брокера и SNMP-агента:
сетевые вызовы изолированы (MQTT-тесты проверяют отказ подключения, устройства —
недоступный адрес).

### Документация

`docs/API.md` — выгрузка `go doc -all` по всем пакетам. Пересобирается из
doc-комментариев в коде:

```sh
bash scripts/gen-docs.sh
```

### Структура

```
server/            main: запускает internal/server.Run()
internal/server/   жизненный цикл, сигналы, SIGHUP-reload, реестр устройств
internal/config/   чтение JSON-конфига
internal/snmp/     опрос устройств, сборка JSON-payload
internal/mqtt/     подключение к брокеру, разбор очереди
internal/message/  тип сообщения (топик + payload)
internal/logging/  настройка slog под journald
testing/erdv1/     ручная диагностика одного SNMP-агента (не для продакшена)
docs/API.md        сгенерированная документация API
scripts/gen-docs.sh
```
