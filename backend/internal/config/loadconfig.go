// Package config 配置加载模块，负责从YAML配置文件和环境变量中加载应用程序配置，
// 支持环境变量覆盖配置文件的能力，方便在不同部署环境中灵活调整配置。
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	"gopkg.in/yaml.v3"
)

// Config 应用程序整体配置结构体，包含服务、数据库、Redis、RabbitMQ和可观测性相关配置
type Config struct {
	Server              ServerConfig        `yaml:"server"`        // 服务配置
	Database            DatabaseConfig      `yaml:"database"`      // 数据库配置
	Redis               RedisConfig         `yaml:"redis"`         // Redis配置
	RabbitMQ            RabbitMQConfig      `yaml:"rabbitmq"`      // RabbitMQ配置
	ObservabilityConfig ObservabilityConfig `yaml:"observability"` // 可观测性配置
}

// ServerConfig 服务配置结构体，定义HTTP服务相关参数
type ServerConfig struct {
	Port int `yaml:"port"` // 服务监听端口号
}

// DatabaseConfig 数据库配置结构体，定义MySQL数据库连接参数
type DatabaseConfig struct {
	Host     string `yaml:"host"`     // 数据库主机地址
	Port     int    `yaml:"port"`     // 数据库端口号
	User     string `yaml:"user"`     // 数据库用户名
	Password string `yaml:"password"` // 数据库密码
	DBName   string `yaml:"dbname"`   // 数据库名称
}

// RedisConfig Redis配置结构体，定义Redis连接参数
type RedisConfig struct {
	Host     string `yaml:"host"`     // Redis主机地址
	Port     int    `yaml:"port"`     // Redis端口号
	Password string `yaml:"password"` // Redis密码
	DB       int    `yaml:"db"`       // Redis数据库编号
}

// RabbitMQConfig RabbitMQ配置结构体，定义RabbitMQ消息队列连接参数
type RabbitMQConfig struct {
	Host     string `yaml:"host"`     // RabbitMQ主机地址
	Port     int    `yaml:"port"`     // RabbitMQ端口号
	Username string `yaml:"username"` // RabbitMQ用户名
	Password string `yaml:"password"` // RabbitMQ密码
}

// ObservabilityConfig 可观测性配置结构体，包含性能分析等可观测性相关配置
type ObservabilityConfig struct {
	Pprof PprofConfig `yaml:"pprof"` // pprof性能分析配置
}

// PprofConfig pprof性能分析配置结构体
type PprofConfig struct {
	Enabled    bool   `yaml:"enabled"`     // 是否启用pprof性能分析
	ApiAddr    string `yaml:"api_addr"`    // API服务pprof监听地址
	WorkerAddr string `yaml:"worker_addr"` // Worker服务pprof监听地址
}

// Load 从指定的YAML文件加载配置，并应用环境变量覆盖
// 参数: filename: YAML配置文件路径
// 返回值: Config: 加载成功后的配置结构体 error: 加载失败时返回错误信息
func Load(filename string) (Config, error) {
	// 读取配置文件内容
	data, err := os.ReadFile(filename)
	if err != nil {
		return Config{}, fmt.Errorf("failed to read config file: %w", err)
	}

	// 解析YAML配置到Config结构体
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", filename, err)
	}

	// 应用环境变量覆盖配置
	ApplyEnvOverrides(&cfg)
	return cfg, nil
}

// ApplyEnvOverrides 应用环境变量覆盖配置，允许通过环境变量动态修改配置
// 支持的环境变量包括：
//   - SERVER_PORT: 服务端口
//   - MYSQL_HOST/MYSQL_PORT/MYSQL_USER/MYSQL_PASSWORD/MYSQL_ROOT_PASSWORD/MYSQL_DATABASE: MySQL数据库配置
//   - REDIS_HOST/REDIS_PORT/REDIS_PASSWORD/REDIS_DB: Redis配置
//   - RABBITMQ_HOST/RABBITMQ_PORT/RABBITMQ_USER/RABBITMQ_PASS: RabbitMQ配置
//
// 参数:cfg: 指向Config结构体的指针，将被直接修改
func ApplyEnvOverrides(cfg *Config) {
	// 配置指针为空时直接返回
	if cfg == nil {
		return
	}
	// 覆盖服务端口配置
	if v := os.Getenv("SERVER_PORT"); v != "" {
		if port, err := strconv.Atoi(v); err == nil {
			cfg.Server.Port = port
		}
	}
	// 覆盖MySQL主机地址
	if v := os.Getenv("MYSQL_HOST"); v != "" {
		cfg.Database.Host = v
	}
	// 覆盖MySQL端口
	if v := os.Getenv("MYSQL_PORT"); v != "" {
		if port, err := strconv.Atoi(v); err == nil {
			cfg.Database.Port = port
		}
	}
	// 覆盖MySQL用户名
	if v := os.Getenv("MYSQL_USER"); v != "" {
		cfg.Database.User = v
	}
	// 覆盖MySQL密码（优先使用MYSQL_ROOT_PASSWORD）
	if v := os.Getenv("MYSQL_ROOT_PASSWORD"); v != "" {
		cfg.Database.Password = v
	}
	// 覆盖MySQL密码（MYSQL_PASSWORD优先级低于MYSQL_ROOT_PASSWORD）
	if v := os.Getenv("MYSQL_PASSWORD"); v != "" {
		cfg.Database.Password = v
	}
	// 覆盖MySQL数据库名
	if v := os.Getenv("MYSQL_DATABASE"); v != "" {
		cfg.Database.DBName = v
	}
	// 覆盖Redis主机地址
	if v := os.Getenv("REDIS_HOST"); v != "" {
		cfg.Redis.Host = v
	}
	// 覆盖Redis端口
	if v := os.Getenv("REDIS_PORT"); v != "" {
		if port, err := strconv.Atoi(v); err == nil {
			cfg.Redis.Port = port
		}
	}
	// 覆盖Redis密码
	if v := os.Getenv("REDIS_PASSWORD"); v != "" {
		cfg.Redis.Password = v
	}
	// 覆盖Redis数据库编号
	if v := os.Getenv("REDIS_DB"); v != "" {
		if db, err := strconv.Atoi(v); err == nil {
			cfg.Redis.DB = db
		}
	}
	// 覆盖RabbitMQ主机地址
	if v := os.Getenv("RABBITMQ_HOST"); v != "" {
		cfg.RabbitMQ.Host = v
	}
	// 覆盖RabbitMQ端口
	if v := os.Getenv("RABBITMQ_PORT"); v != "" {
		if port, err := strconv.Atoi(v); err == nil {
			cfg.RabbitMQ.Port = port
		}
	}
	// 覆盖RabbitMQ用户名
	if v := os.Getenv("RABBITMQ_USER"); v != "" {
		cfg.RabbitMQ.Username = v
	}
	// 覆盖RabbitMQ密码
	if v := os.Getenv("RABBITMQ_PASS"); v != "" {
		cfg.RabbitMQ.Password = v
	}
}

// LoadLocalDev 加载本地开发配置，如果配置文件不存在则使用默认配置
// 参数:filename: YAML配置文件路径
// 返回值: Config: 加载成功后的配置结构体 bool: 是否使用了默认配置，true表示使用了默认配置 error: 加载失败时返回错误信息
func LoadLocalDev(filename string) (Config, bool, error) {
	// 尝试从配置文件加载
	cfg, err := Load(filename)
	if err == nil {
		// 加载成功，返回配置并标记未使用默认配置
		return cfg, false, nil
	}
	// 如果是文件不存在错误，则使用默认配置
	if errors.Is(err, os.ErrNotExist) {
		return DefaultLocalConfig(), true, nil
	}
	// 其他错误直接返回
	return Config{}, false, err
}

// DefaultLocalConfig 返回本地开发环境的默认配置
// 返回值: Config: 包含默认配置结构体
func DefaultLocalConfig() Config {
	// 初始化默认配置
	cfg := Config{
		Server: ServerConfig{
			Port: 8080,
		},
		Database: DatabaseConfig{
			Host:     "localhost",
			Port:     3306,
			User:     "root",
			Password: "123456",
			DBName:   "feedsystem",
		},
		Redis: RedisConfig{
			Host:     "localhost",
			Port:     6379,
			Password: "123456",
			DB:       0,
		},
		RabbitMQ: RabbitMQConfig{
			Host:     "localhost",
			Port:     5672,
			Username: "admin",
			Password: "password123",
		},
		ObservabilityConfig: ObservabilityConfig{
			Pprof: PprofConfig{
				Enabled:    true,
				ApiAddr:    "localhost:6060",
				WorkerAddr: "localhost:6061",
			},
		},
	}
	// 应用环境变量覆盖默认配置
	ApplyEnvOverrides(&cfg)
	return cfg
}
