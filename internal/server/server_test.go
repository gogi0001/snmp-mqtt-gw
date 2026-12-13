package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

const testConfigWithDevice = `{
	"mqtt": {"server": "tcp://127.0.0.1:1883"},
	"devices": [{
		"name": "dev1",
		"address": "invalid.invalid",
		"port": 161,
		"community": "public",
		"snmp_version": "2c",
		"snmp_timeout": 1,
		"poll_interval": 10,
		"channels": [{"name": "sysName", "oid": "1.3.6.1.2.1.1.5.0"}]
	}]
}`

const testConfigWithoutDevices = `{
	"mqtt": {"server": "tcp://127.0.0.1:1883"},
	"devices": []
}`

func writeConfig(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
}

func startManager(t *testing.T, path string) *reloadManager {
	t.Helper()
	rm, err := newReloadManager(path)
	if err != nil {
		t.Fatal(err)
	}
	return rm
}

func startDeviceForTest(t *testing.T, rm *reloadManager) *runningDevice {
	t.Helper()
	rm.mu.Lock()
	err := rm.startDevice(&rm.configuration.Devices[0])
	rd := rm.devices["dev1"]
	rm.mu.Unlock()
	if err != nil {
		t.Fatalf("startDevice: %v", err)
	}
	if rd == nil {
		t.Fatal("device dev1 is not registered")
	}
	return rd
}

// Удаление устройства из конфига раньше вешало reload намертво:
// stopDevice повторно брал rm.mu под уже захваченной блокировкой.
func TestReloadRemovesDeviceWithoutDeadlock(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.json")
	writeConfig(t, cfgPath, testConfigWithDevice)

	rm := startManager(t, cfgPath)
	defer rm.shutdown()
	rd := startDeviceForTest(t, rm)

	writeConfig(t, cfgPath, testConfigWithoutDevices)

	reloaded := make(chan error, 1)
	go func() { reloaded <- rm.reload() }()

	select {
	case err := <-reloaded:
		if err != nil {
			t.Fatalf("reload: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reload deadlocked")
	}

	select {
	case <-rd.done:
	case <-time.After(2 * time.Second):
		t.Fatal("removed device keeps running")
	}

	rm.mu.RLock()
	_, exists := rm.devices["dev1"]
	rm.mu.RUnlock()
	if exists {
		t.Fatal("removed device is still registered")
	}
}

func TestReloadAddsDevice(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.json")
	writeConfig(t, cfgPath, testConfigWithoutDevices)

	rm := startManager(t, cfgPath)
	defer rm.shutdown()

	writeConfig(t, cfgPath, testConfigWithDevice)
	if err := rm.reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}

	rm.mu.RLock()
	rd, exists := rm.devices["dev1"]
	rm.mu.RUnlock()
	if !exists {
		t.Fatal("device dev1 was not started by reload")
	}

	select {
	case <-rd.done:
		t.Fatal("newly started device exited immediately")
	case <-time.After(50 * time.Millisecond):
	}
}

// Битый конфиг не должен ронять уже работающие устройства.
func TestReloadWithBrokenConfigKeepsDevices(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.json")
	writeConfig(t, cfgPath, testConfigWithDevice)

	rm := startManager(t, cfgPath)
	defer rm.shutdown()
	rd := startDeviceForTest(t, rm)

	writeConfig(t, cfgPath, "{not a json")
	if err := rm.reload(); err == nil {
		t.Fatal("expected error for broken config")
	}

	rm.mu.RLock()
	_, exists := rm.devices["dev1"]
	rm.mu.RUnlock()
	if !exists {
		t.Fatal("device disappeared after failed reload")
	}

	select {
	case <-rd.done:
		t.Fatal("device stopped after failed reload")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestShutdownStopsDevices(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.json")
	writeConfig(t, cfgPath, testConfigWithDevice)

	rm := startManager(t, cfgPath)
	rd := startDeviceForTest(t, rm)

	stopped := make(chan struct{})
	go func() {
		rm.shutdown()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not return")
	}

	select {
	case <-rd.done:
	default:
		t.Fatal("device goroutine is still running after shutdown")
	}
}
