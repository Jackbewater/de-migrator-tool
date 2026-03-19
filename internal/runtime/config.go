package runtime

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

type RuntimeConfig struct {
	BaseURL   string
	AccessKey string
	SecretKey string

	DBHost     string
	DBPort     int
	DBName     string
	DBUser     string
	DBPassword string
}

func LoadRuntimeConfig(path string) (RuntimeConfig, error) {
	var cfg RuntimeConfig
	if strings.TrimSpace(path) == "" {
		return cfg, errors.New("config path is empty")
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}

	m := map[string]any{}
	if err := yaml.Unmarshal(raw, &m); err != nil {
		return cfg, err
	}

	cfg.BaseURL = firstNonEmpty(
		getString(m, "host_v2"),
		getString(m, "base_url"),
	)
	cfg.AccessKey = firstNonEmpty(
		getString(m, "access_key_v2"),
		getString(m, "access_key"),
	)
	cfg.SecretKey = firstNonEmpty(
		getString(m, "secret_key_v2"),
		getString(m, "secret_key"),
	)

	cfg.DBHost = getString(m, "db_host")
	cfg.DBPort = getInt(m, "db_port", 3306)
	cfg.DBName = getString(m, "db_name")
	cfg.DBUser = getString(m, "db_user")
	cfg.DBPassword = getString(m, "db_password")

	if cfg.BaseURL == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return cfg, errors.New("host_v2/access_key_v2/secret_key_v2 (or base_url/access_key/secret_key) is required")
	}
	if cfg.DBHost == "" || cfg.DBName == "" || cfg.DBUser == "" {
		return cfg, errors.New("db_host/db_name/db_user is required")
	}

	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	return cfg, nil
}

func (c RuntimeConfig) DSN() string {
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=true&loc=Local", c.DBUser, c.DBPassword, c.DBHost, c.DBPort, c.DBName)
}

func getString(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if ok {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(fmt.Sprintf("%v", v))
}

func getInt(m map[string]any, key string, def int) int {
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch t := v.(type) {
	case int:
		return t
	case int64:
		return int(t)
	case float64:
		return int(t)
	case string:
		i, err := strconv.Atoi(strings.TrimSpace(t))
		if err != nil {
			return def
		}
		return i
	default:
		return def
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
