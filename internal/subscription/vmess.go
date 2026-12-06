package subscription

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/gofrs/uuid/v5"
)

type VMessOptions struct {
	Name       string `yaml:"name"`
	Server     string `yaml:"server"`
	UUID       string `yaml:"uuid"`
	Security   string `yaml:"security"`
	AlterID    int    `yaml:"alter_id"`
	Transport  string `yaml:"transport"`
	TLS        bool   `yaml:"tls"`
	ServerName string `yaml:"server_name"`
	WSPath     string `yaml:"ws_path"`
	WSHost     string `yaml:"ws_host"`
}

func (options VMessOptions) Node() (Node, error) {
	host, port, err := splitHostPort(options.Server)
	if err != nil {
		return Node{}, err
	}
	id, err := uuid.FromString(options.UUID)
	if err != nil {
		return Node{}, errors.New("VMess requires a valid UUID")
	}
	node := Node{
		Type: TypeVMess, Name: options.Name, Host: host, Port: port, UUID: id.String(),
		Security: options.Security, AlterID: options.AlterID, Transport: options.Transport,
		TLS: options.TLS, SNI: strings.ToLower(options.ServerName),
		WSPath: options.WSPath, WSHost: strings.ToLower(options.WSHost),
	}
	if node.Transport == "" {
		node.Transport = "tcp"
	}
	if node.Security == "" {
		node.Security = "auto"
	} else if node.Security == "zero" {
		// Both names select the same payload mode in sing-vmess.
		node.Security = "none"
	}
	if node.TLS && node.SNI == "" {
		node.SNI = node.Host
	}
	if node.Transport == "ws" {
		if node.WSPath == "" {
			node.WSPath = "/"
		}
		if node.WSHost == "" {
			node.WSHost = node.Endpoint()
		}
	}
	return node, node.Validate()
}

func (node Node) validateVMess() error {
	if _, err := uuid.FromString(node.UUID); err != nil {
		return errors.New("VMess requires a valid UUID")
	}
	if node.AlterID < 0 || node.AlterID > 65535 {
		return errors.New("VMess alter_id must be between 0 and 65535")
	}
	switch node.Security {
	case "auto", "none", "aes-128-cfb", "aes-128-gcm", "chacha20-poly1305":
	default:
		return errors.New("unsupported VMess payload security")
	}
	if !node.TLS && node.SNI != "" {
		return errors.New("VMess server_name requires TLS")
	}
	if strings.ContainsAny(node.SNI, " \t\r\n/\x00") {
		return errors.New("invalid VMess server_name")
	}
	switch node.Transport {
	case "tcp":
		if node.WSPath != "" || node.WSHost != "" {
			return errors.New("VMess ws_path and ws_host require the ws transport")
		}
	case "ws":
		if _, err := url.ParseRequestURI(node.WSPath); err != nil || !strings.HasPrefix(node.WSPath, "/") ||
			strings.ContainsAny(node.WSPath, "\r\n\x00#") {
			return errors.New("invalid VMess WebSocket path")
		}
		host, err := url.Parse("http://" + node.WSHost)
		if err != nil || host.Hostname() == "" || host.Host != node.WSHost {
			return errors.New("invalid VMess WebSocket Host")
		}
	default:
		return errors.New("unsupported VMess transport, expected tcp or ws")
	}
	return nil
}

type linkNumber int

func (number *linkNumber) UnmarshalJSON(raw []byte) error {
	var value string
	switch {
	case len(raw) != 0 && raw[0] == '"':
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
	case string(raw) != "null":
		value = string(raw)
	}
	if value == "" {
		*number = 0
		return nil
	}
	parsed, err := strconv.ParseUint(value, 10, 16)
	if err != nil {
		return errors.New("VMess share link requires an integer port and alterId")
	}
	*number = linkNumber(parsed)
	return nil
}

func parseVMess(link string) (Node, error) {
	body, label, _ := strings.Cut(strings.TrimPrefix(link, "vmess://"), "#")
	data, err := decodeBase64(body)
	if err != nil {
		return Node{}, errors.New("invalid Base64 in VMess share link")
	}
	var wire struct {
		Name       string     `json:"ps"`
		Address    string     `json:"add"`
		Port       linkNumber `json:"port"`
		UUID       string     `json:"id"`
		AlterID    linkNumber `json:"aid"`
		Security   string     `json:"scy"`
		Transport  string     `json:"net"`
		HeaderType string     `json:"type"`
		Host       string     `json:"host"`
		Path       string     `json:"path"`
		TLS        string     `json:"tls"`
		ServerName string     `json:"sni"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return Node{}, errors.New("invalid JSON options in VMess share link")
	}
	if wire.TLS != "" && wire.TLS != "none" && wire.TLS != "tls" {
		return Node{}, errors.New("unsupported VMess share link TLS mode")
	}
	if wire.HeaderType != "" && wire.HeaderType != "none" {
		return Node{}, errors.New("unsupported VMess share link transport header")
	}
	options := VMessOptions{
		Name: wire.Name, Server: net.JoinHostPort(strings.TrimSuffix(strings.TrimPrefix(wire.Address, "["), "]"), strconv.Itoa(int(wire.Port))),
		UUID: wire.UUID, AlterID: int(wire.AlterID), Security: wire.Security, Transport: wire.Transport,
		TLS: wire.TLS == "tls",
	}
	if options.Name == "" {
		options.Name = decodeFragment(label)
	}
	if options.TLS {
		options.ServerName = wire.ServerName
	}
	if options.Transport == "ws" {
		options.WSHost = wire.Host
		options.WSPath = wire.Path
	}
	node, err := options.Node()
	if err != nil {
		return Node{}, fmt.Errorf("invalid VMess share link: %w", err)
	}
	return node, nil
}
