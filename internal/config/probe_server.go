package config

import "proxy-selector/internal/speedtest"

type probeServerFile struct {
	config speedtest.ServerConfig
}

func (file *probeServerFile) UnmarshalYAML(decode func(any) error) error {
	file.config = speedtest.DefaultServerConfig()
	return decode(&file.config)
}
