// API 服务入口
// 负责初始化配置、数据库、Redis、RabbitMQ 等依赖，
// 然后启动 HTTP 服务器提供 RESTful API 服务。
package main

import (
	"context"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/db"
	apphttp "feedsystem_video_go/internal/http"
	rabbitmq "feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/observability"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

// main API 服务主函数
// 执行流程：
//  1. 加载 .env 环境变量（本地开发用）
//  2. 从 YAML 文件或环境变量加载配置
//  3. 连接 MySQL 数据库并执行自动迁移
//  4. 连接 Redis（可选，失败则降级为纯数据库模式）
//  5. 连接 RabbitMQ（可选，失败则降级为同步模式）
//  6. 启动 pprof 性能分析服务（可选）
//  7. 注册所有路由并启动 HTTP 服务器
func main() {
	// 1. 加载 .env 文件（本地开发环境使用，生产环境可忽略）
	if err := godotenv.Load(); err != nil {
		log.Println(".env not found; continuing")
	}

	// 2. 加载配置文件，支持通过 CONFIG_PATH 环境变量指定路径
	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		configPath = "configs/config.yaml"
	}
	log.Printf("Loading config from %s", configPath)
	cfg, usedDefault, err := config.LoadLocalDev(configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}
	if usedDefault {
		log.Printf("Config File %s not found, using default local config", configPath)
	} else {
		log.Printf("Config loaded from file: %s", configPath)
	}

	// 3. 连接 MySQL 数据库并执行自动建表
	sqlDB, err := db.NewDB(cfg.Database)
	if err != nil {
		log.Fatalf("Failed to connect database: %v", err)
	} //AutoMigrate 自动迁移数据库表结构
	if err := db.AutoMigrate(sqlDB); err != nil {
		log.Fatalf("Failed to auto migrate database: %v", err)
	}
	defer db.CloseDB(sqlDB)

	// 4. 连接 Redis（可选组件，连接失败自动降级，缓存功能不可用）
	cache, err := rediscache.NewFromEnv(&cfg.Redis)
	if err != nil {
		log.Printf("Redis config error (cache disabled): %v", err)
		cache = nil
	} else {
		pingCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if err := cache.Ping(pingCtx); err != nil {
			log.Printf("Redis not available (cache disabled): %v", err)
			_ = cache.Close()
			cache = nil
		} else {
			defer cache.Close()
			log.Printf("Redis connected (cache enabled)")
		}
	}

	// 5. 连接 RabbitMQ（可选组件，连接失败自动降级，异步任务改为同步执行）
	rmq, err := rabbitmq.NewRabbitMQ(&cfg.RabbitMQ)
	if err != nil {
		log.Printf("RabbitMQ config error (disabled): %v", err)
		rmq = nil
	} else {
		defer rmq.Close()
		log.Printf("RabbitMQ connected")
	}

	// 6. 启动 pprof 性能分析服务（可选，默认监听 6060 端口）
	pprofServer, err := observability.NewPprofServer(
		"API",
		cfg.ObservabilityConfig.Pprof.Enabled,
		cfg.ObservabilityConfig.Pprof.ApiAddr,
	)
	if err != nil {
		log.Printf("Failed to start API pprof server: %v", err)
	}
	if pprofServer != nil {
		defer pprofServer.Close()
	}

	// 7. 注册所有路由并启动 HTTP 服务器
	r := apphttp.SetRouter(sqlDB, cache, rmq)
	log.Printf("Server is running on port %d", cfg.Server.Port)
	if err := r.Run(":" + strconv.Itoa(cfg.Server.Port)); err != nil {
		log.Fatalf("Failed to run server: %v", err)
	}
}
