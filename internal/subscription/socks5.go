package subscription

import (
	"errors"
	"net/url"
)

type SOCKS5Options struct {
	Name     string `yaml:"name"`
	Server   string `yaml:"server"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
}

func (options SOCKS5Options) Node() (Node, error) {
	host, port, err := splitHostPort(options.Server)
	if err != nil {
		return Node{}, err
	}
	node := Node{
		Type: TypeSOCKS5, Name: options.Name, Host: host, Port: port,
		Username: options.Username, Password: options.Password,
	}
	return node, node.Validate()
}

func (node Node) validateSOCKS5() error {
	if (node.Username == "") != (node.Password == "") {
		return errors.New("SOCKS5 username and password must be set together")
	}
	if len(node.Username) > 255 || len(node.Password) > 255 {
		return errors.New("SOCKS5 username and password may contain at most 255 bytes each")
	}
	return nil
}

func parseSOCKS5(link string) (Node, error) {
	parsed, err := url.Parse(link)
	if err != nil {
		return Node{}, errors.New("invalid SOCKS5 share link")
	}
	if parsed.RawQuery != "" || (parsed.Path != "" && parsed.Path != "/") {
		return Node{}, errors.New("unsupported SOCKS5 share link options")
	}
	options := SOCKS5Options{Server: parsed.Host, Name: parsed.Fragment}
	if parsed.User != nil {
		options.Username = parsed.User.Username()
		options.Password, _ = parsed.User.Password()
		if options.Username == "" || options.Password == "" {
			return Node{}, errors.New("invalid SOCKS5 share link credentials")
		}
	}
	return options.Node()
}
